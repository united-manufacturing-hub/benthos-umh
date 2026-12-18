//go:build specification

// Copyright 2026 UMH Systems GmbH
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Tests that pin the sparkplug_b input's session, STATE and command behavior; each test name starts with its requirement ID.

package sparkplug_plugin_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
)

type inputSettings struct {
	urls         []string
	clientID     string
	qos          int
	cleanSession bool
	groupID      string
	edgeNodeID   string
	role         string
	groups       []string
	// topLevel is YAML under sparkplug_b, indented by two spaces
	topLevel string
}

func (s inputSettings) yaml() string {
	subscription := ""
	if len(s.groups) > 0 {
		subscription = fmt.Sprintf("  subscription:\n    groups: %s\n", yamlList(s.groups...))
	}
	return fmt.Sprintf(`sparkplug_b:
  mqtt:
    urls: %s
    client_id: %q
    qos: %d
    clean_session: %t
    connect_timeout: 2s
    keep_alive: 30s
  identity:
    group_id: %q
    edge_node_id: %q
  role: %s
%s%s`, yamlList(s.urls...), s.clientID, s.qos, s.cleanSession, s.groupID, s.edgeNodeID, s.role, subscription, s.topLevel)
}

// newInputSettings returns settings with a unique client, group and host ID, connected through the given URLs.
func newInputSettings(role string, urls ...string) inputSettings {
	return inputSettings{
		urls:         urls,
		clientID:     uniqueName("input-"),
		qos:          1,
		cleanSession: true,
		groupID:      uniqueName("group"),
		edgeNodeID:   uniqueName("host"),
		role:         role,
	}
}

func (s inputSettings) stateTopic() string {
	return "spBv1.0/STATE/" + s.edgeNodeID
}

func (s inputSettings) nodeTopic(messageType string, edgeNode string) string {
	return "spBv1.0/" + s.groupID + "/" + messageType + "/" + edgeNode
}

func (s inputSettings) subscribedLog(group string) string {
	return "Subscribed to Sparkplug topic: spBv1.0/" + group + "/#"
}

func payloadsEqual(text string) func(observedMessage) bool {
	return func(message observedMessage) bool { return string(message.Payload) == text }
}

func countMatching(messages []observedMessage, match func(observedMessage) bool) int {
	count := 0
	for _, message := range messages {
		if match(message) {
			count++
		}
	}
	return count
}

func rebirthRequestsOn(watcher *observer, topic string) int {
	return countMatching(watcher.onTopic(topic), func(message observedMessage) bool { return isRebirthRequest(message.Payload) })
}

func metadataOf(message *service.Message, key string) string {
	value, _ := message.MetaGet(key)
	return value
}

func releasedAfter(delay time.Duration) <-chan struct{} {
	released := make(chan struct{})
	time.AfterFunc(delay, func() { close(released) })
	return released
}

func pluginPublishIndex(proxy *faultProxy, connection int, topic string, payload string) int {
	for index, event := range proxy.pluginPublishes(connection) {
		if event.topic == topic && (payload == "" || string(event.payload) == payload) {
			return index
		}
	}
	return -1
}

// Sparkplug 2.2 p.9 §3.7.1; 3.0 no tck-id. Differs from 2.2 and 3.0 (failure, non-default setting).
var _ = Describe("IN-SESS-01 note: a connect timeout with several brokers leaves a second client with the same client ID", Label(specificationLabel), func() {
	It("makes the broker disconnect one client each time the other connects", func() {
		silent := newSilentListener()
		proxy := newFaultProxy()
		settings := newInputSettings("secondary_passive", silent.url(), proxy.url())
		startInput(settings.yaml())

		Eventually(func() int { return brokerTakeovers(settings.clientID) }, 40*time.Second, 500*time.Millisecond).
			Should(BeNumerically(">=", 2))
		Expect(connectPackets(proxy, settings.clientID)).To(BeNumerically(">=", 3))
		AddReportEntry("broker takeovers", brokerTakeovers(settings.clientID))
		AddReportEntry("CONNECT packets with the client ID", connectPackets(proxy, settings.clientID))
	})
})

// Sparkplug 2.2 no rule; 3.0 message-flow-phid-sparkplug-clean-session-311. Differs from 3.0 only (non-default setting).
var _ = Describe("IN-SESS-02 note: clean_session false", Label(specificationLabel), func() {
	It("drops a message the broker queued for the session when it arrives before the connect handler subscribed its group", func() {
		proxy := newFaultProxy()
		settings := newInputSettings("secondary_passive", proxy.url())
		settings.cleanSession = false
		firstGroup := uniqueName("group")
		settings.groups = []string{firstGroup, settings.groupID}

		firstRun := startInput(settings.yaml())
		firstRun.waitForLog(settings.subscribedLog(settings.groupID))
		firstRun.stop()

		edge := connectTestClient(uniqueName("edge"))
		queuedTopic := settings.nodeTopic("NBIRTH", "queued")
		publishTo(edge, queuedTopic, sparkplugPayload(0, longMetric("temperature", 1, 20)))

		// the connect handler subscribes the second group only after the first SUBACK, which the broker sends after the queued message
		proxy.setBrokerRule(func(_ int, packet mqttPacket) (<-chan struct{}, []byte) {
			if packet.head.packetType == mqttPacketSuback {
				return releasedAfter(time.Second), nil
			}
			return nil, nil
		})
		secondRun := startInput(settings.yaml())
		secondRun.waitForLog("Received message on unhandled topic: " + queuedTopic)
		secondRun.waitForLog(settings.subscribedLog(settings.groupID))

		publishTo(edge, settings.nodeTopic("NBIRTH", "live"), sparkplugPayload(0, longMetric("temperature", 1, 21)))
		secondRun.waitForMessageWith("spb_edge_node_id", "live")
		Expect(secondRun.messagesWith("spb_edge_node_id", "queued")).To(BeEmpty())
	})

	It("handles a queued message after a reconnect of the same client with the route of the earlier connection", func() {
		proxy := newFaultProxy()
		settings := newInputSettings("secondary_passive", proxy.url())
		settings.cleanSession = false
		settings.groups = []string{uniqueName("group"), settings.groupID}
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		proxy.refuseConnections(true)
		proxy.dropConnections()
		input.waitForLog("MQTT connection lost")
		edge := connectTestClient(uniqueName("edge"))
		duringTopic := settings.nodeTopic("NBIRTH", "during")
		publishTo(edge, duringTopic, sparkplugPayload(0, longMetric("temperature", 1, 20)))

		// the queued message must arrive before the second SUBSCRIBE, because paho adds a route when Subscribe is called
		proxy.setBrokerRule(func(_ int, packet mqttPacket) (<-chan struct{}, []byte) {
			if packet.head.packetType == mqttPacketSuback {
				return releasedAfter(time.Second), nil
			}
			return nil, nil
		})
		proxy.refuseConnections(false)
		input.waitForMessageWith("spb_edge_node_id", "during")
		if why := inSessionQueuedBeforeResubscribe(proxy, duringTopic); why != "" {
			Fail("could not set the test up: " + why)
		}
		Expect(input.logs.text()).NotTo(ContainSubstring(pluginLogText("unhandled topic")))
	})
})

// inSessionQueuedBeforeResubscribe returns "" when the queued message arrived before the second SUBSCRIBE, otherwise the reason.
func inSessionQueuedBeforeResubscribe(proxy *faultProxy, topic string) string {
	subscribes := map[int]int{}
	for _, event := range proxy.events() {
		if event.fromPlugin && event.packetType == mqttPacketSubscribe {
			subscribes[event.connection]++
			continue
		}
		if event.fromPlugin || event.connection < 2 || event.packetType != mqttPacketPublish || event.topic != topic {
			continue
		}
		if subscribes[event.connection] >= 2 {
			return fmt.Sprintf("the queued message arrived after the input subscribed its group again on connection %d", event.connection)
		}
		return ""
	}
	return "the broker delivered the queued message on no reconnected connection"
}

// inSessionRefusalReturnCodes returns "" when a SUBACK was rewritten and every rewritten one has only return code 0x80, otherwise the reason.
func inSessionRefusalReturnCodes(refusals [][]byte) string {
	if len(refusals) == 0 {
		return "the proxy rewrote no SUBACK"
	}
	for _, raw := range refusals {
		reader := bytes.NewReader(raw)
		head, consumed, err := readPacketHead(reader)
		if err != nil {
			return "a rewritten SUBACK does not parse: " + err.Error()
		}
		packet, err := readPacketRest(reader, head, consumed)
		if err != nil {
			return "a rewritten SUBACK does not parse: " + err.Error()
		}
		returnCodes := packet.raw[len(packet.raw)-head.remainingLength+2:]
		if len(returnCodes) == 0 || head.packetType != mqttPacketSuback {
			return fmt.Sprintf("a rewritten packet is no SUBACK with return codes: % x", raw)
		}
		for _, code := range returnCodes {
			if code != 0x80 {
				return fmt.Sprintf("a rewritten SUBACK carries the return code %#x", code)
			}
		}
	}
	return ""
}

// Sparkplug 2.2 p.21 §8.1; 3.0 message-flow-phid-sparkplug-subscription, host-topic-phid-birth-sub-required. Differs from 3.0 only (failure).
var _ = Describe("IN-SESS-03 and IN-STATE-12: a subscription error ends the connect handler", Label(specificationLabel), func() {
	It("fails the group # on every connect, keeps the earlier groups, skips the later groups and the STATE birth, and sends a rebirth request as the first publish", func() {
		proxy := newFaultProxy()
		settings := newInputSettings("primary", proxy.url())
		laterGroup := uniqueName("group")
		settings.groups = []string{settings.groupID, "#", laterGroup}
		watcher := newObserver(settings.stateTopic(), "spBv1.0/"+settings.groupID+"/#", "spBv1.0/"+laterGroup+"/#")
		input := startInput(settings.yaml())
		input.waitForLog("Failed to subscribe to topic spBv1.0/#/#")

		edge := connectTestClient(uniqueName("edge"))
		// "late" first: the broker forwards in order, so a subscribed later group would make the input emit "late" before "early"
		publishTo(edge, "spBv1.0/"+laterGroup+"/NDATA/late", sparkplugPayload(1, longMetric("temperature", 1, 20)))
		publishTo(edge, settings.nodeTopic("NDATA", "early"), sparkplugPayload(1, longMetric("temperature", 1, 20)))
		input.waitForMessageWith("spb_edge_node_id", "early")
		Eventually(func() int { return rebirthRequestsOn(watcher, settings.nodeTopic("NCMD", "early")) }, 10*time.Second).Should(Equal(1))
		Consistently(func() []*service.Message { return input.messagesWith("spb_edge_node_id", "late") }, 2*time.Second).Should(BeEmpty())

		Expect(countMatching(watcher.onTopic(settings.stateTopic()), payloadsEqual("ONLINE"))).To(BeZero())
		firstPublishes := proxy.pluginPublishes(1)
		Expect(firstPublishes).NotTo(BeEmpty())
		Expect(firstPublishes[0].topic).To(Equal(settings.nodeTopic("NCMD", "early")))
		pluginLogText("Subscribed to Sparkplug topic: ")
		Expect(input.logs.text()).NotTo(ContainSubstring(settings.subscribedLog(laterGroup)))

		proxy.dropConnections()
		Eventually(func() int { return input.logs.count("Failed to subscribe to topic spBv1.0/#/#") }, 30*time.Second).Should(Equal(2))
		Consistently(func() int { return pluginPublishIndex(proxy, 2, settings.stateTopic(), "ONLINE") }, 2*time.Second).Should(Equal(-1))
	})

	It("logs a subscription that the broker refuses with SUBACK return code 0x80 as successful, and the primary publishes its STATE birth", func() {
		proxy := newFaultProxy()
		settings := newInputSettings("primary", proxy.url())
		// the broker grants the subscription; the proxy turns the SUBACK into a refusal
		var rewrittenMu sync.Mutex
		var rewritten [][]byte
		proxy.setBrokerRule(func(_ int, packet mqttPacket) (<-chan struct{}, []byte) {
			if packet.head.packetType != mqttPacketSuback {
				return nil, nil
			}
			refused := append([]byte(nil), packet.raw...)
			returnCodes := packet.head.remainingLength - 2
			for index := len(refused) - returnCodes; index < len(refused); index++ {
				refused[index] = 0x80
			}
			rewrittenMu.Lock()
			rewritten = append(rewritten, refused)
			rewrittenMu.Unlock()
			return nil, refused
		})
		watcher := newObserver(settings.stateTopic())
		input := startInput(settings.yaml())

		input.waitForLog(settings.subscribedLog(settings.groupID))
		rewrittenMu.Lock()
		refusals := append([][]byte(nil), rewritten...)
		rewrittenMu.Unlock()
		if why := inSessionRefusalReturnCodes(refusals); why != "" {
			Fail("could not set the test up: " + why)
		}
		Eventually(func() int { return countMatching(watcher.onTopic(settings.stateTopic()), payloadsEqual("ONLINE")) }, 10*time.Second).
			Should(Equal(1))
		Expect(input.logs.text()).NotTo(ContainSubstring(pluginLogText("Failed to subscribe")))
	})
})

// Sparkplug 2.2 p.21 §8.1; 3.0 no tck-id. Differs from 3.0 only.
var _ = Describe("IN-SESS-04 note: a node that kept publishing during an outage", Label(specificationLabel), func() {
	It("shows a seq gap after the reconnect, and the input keeps its alias cache", func() {
		proxy := newFaultProxy()
		settings := newInputSettings("secondary_active", proxy.url())
		watcher := newObserver(settings.nodeTopic("NCMD", "node1"))
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		edge := connectTestClient(uniqueName("edge"))
		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, longMetric("temperature", 7, 20)))
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(1, longMetric("", 7, 21)))
		input.waitForMessageWith("spb_sequence", "1")

		proxy.refuseConnections(true)
		proxy.dropConnections()
		input.waitForLog("MQTT connection lost")
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(2, longMetric("", 7, 22)))
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(3, longMetric("", 7, 23)))
		proxy.refuseConnections(false)
		Eventually(func() int { return input.logs.count(settings.subscribedLog(settings.groupID)) }, 30*time.Second).Should(Equal(2))

		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(4, longMetric("", 7, 24)))
		afterOutage := input.waitForMessageWith("spb_sequence", "4")
		Expect(metadataOf(afterOutage, "spb_metric_name")).To(Equal("temperature"))
		input.waitForLog(fmt.Sprintf("Sequence gap detected for device %s/node1: expected 2, got 4", settings.groupID))
		Eventually(func() int { return rebirthRequestsOn(watcher, settings.nodeTopic("NCMD", "node1")) }, 10*time.Second).Should(Equal(1))
		Expect(input.messagesWith("spb_sequence", "2")).To(BeEmpty())
		Expect(input.messagesWith("spb_sequence", "3")).To(BeEmpty())
	})
})

// queueSequenceGapDuringOutage buffers a DATA with a seq gap, drops the connection and refuses reconnects, so the rebirth request is sent while paho reconnects.
func queueSequenceGapDuringOutage(input *inputUnderTest, proxy *faultProxy, settings inputSettings, watcher *observer) {
	edge := connectTestClient(uniqueName("edge"))
	publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, longMetric("temperature", 7, 20)))
	input.waitForMessageWith("spb_message_type", "NBIRTH")

	// the pipeline takes one or two messages past the blocked consumer; the rest stay in the input's buffer
	input.blockConsumer()
	for seq := uint64(1); seq <= 4; seq++ {
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(seq, longMetric("", 7, 20+seq)))
	}
	publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(9, longMetric("", 7, 29)))
	Consistently(func() int { return rebirthRequestsOn(watcher, settings.nodeTopic("NCMD", "node1")) }, time.Second).Should(BeZero())

	proxy.refuseConnections(true)
	proxy.dropConnections()
	input.waitForLog("MQTT connection lost")
	input.releaseConsumer()
	input.waitForLog(fmt.Sprintf("Sending sequence-gap rebirth for %s/node1", settings.groupID))
}

// Sparkplug 2.2 p.17 §7.5.1, p.30 §10, p.20-21 §8.1; 3.0 host-topic-phid-birth-message, operational-behavior-host-application-connect-birth, operational-behavior-primary-application-state-with-multiple-servers-state and 1 more. Differs from 2.2 and 3.0 (timing, non-default setting).
var _ = Describe("IN-STATE-05 and its note: a rebirth request before the STATE birth", Label(specificationLabel), func() {
	It("publishes a rebirth request triggered by a message that arrives between the subscription and the STATE birth", func() {
		proxy := newFaultProxy()
		settings := newInputSettings("primary", proxy.url())
		releaseSuback := make(chan struct{})
		proxy.setBrokerRule(func(_ int, packet mqttPacket) (<-chan struct{}, []byte) {
			if packet.head.packetType == mqttPacketSuback {
				return releaseSuback, nil
			}
			return nil, nil
		})
		ncmdTopic := settings.nodeTopic("NCMD", "node1")
		watcher := newObserver(settings.stateTopic(), ncmdTopic)
		startInput(settings.yaml())
		proxy.waitForEvent("could not set the test up: the proxy held no SUBACK", func(event proxyEvent) bool {
			return !event.fromPlugin && event.packetType == mqttPacketSuback && event.held
		})

		edge := connectTestClient(uniqueName("edge"))
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(1, longMetric("temperature", 7, 20)))
		Eventually(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 10*time.Second).Should(Equal(1))
		Expect(countMatching(watcher.onTopic(settings.stateTopic()), payloadsEqual("ONLINE"))).To(BeZero())

		close(releaseSuback)
		Eventually(func() int { return countMatching(watcher.onTopic(settings.stateTopic()), payloadsEqual("ONLINE")) }, 10*time.Second).
			Should(Equal(1))
		requestIndex := pluginPublishIndex(proxy, 1, ncmdTopic, "")
		Expect(requestIndex).To(BeNumerically(">=", 0), "rebirth request on the first connection")
		Expect(requestIndex).To(BeNumerically("<", pluginPublishIndex(proxy, 1, settings.stateTopic(), "ONLINE")))
	})

	It("publishes a rebirth request that paho stored during the reconnect before the STATE birth of the new connection", func() {
		proxy := newFaultProxy()
		settings := newInputSettings("primary", proxy.url())
		ncmdTopic := settings.nodeTopic("NCMD", "node1")
		watcher := newObserver(settings.stateTopic(), ncmdTopic)
		input := startInput(settings.yaml())
		Eventually(func() int { return countMatching(watcher.onTopic(settings.stateTopic()), payloadsEqual("ONLINE")) }, 10*time.Second).
			Should(Equal(1))

		queueSequenceGapDuringOutage(input, proxy, settings, watcher)
		input.waitForLog(fmt.Sprintf("Timed out publishing sequence-gap rebirth for %s/node1 after 5s", settings.groupID))

		releaseSuback := make(chan struct{})
		proxy.setBrokerRule(func(_ int, packet mqttPacket) (<-chan struct{}, []byte) {
			if packet.head.packetType == mqttPacketSuback {
				return releaseSuback, nil
			}
			return nil, nil
		})
		proxy.refuseConnections(false)
		reconnected := proxy.waitForEvent("rebirth request on the new connection", func(event proxyEvent) bool {
			return event.connection > 1 && event.fromPlugin && event.topic == ncmdTopic
		})
		Expect(pluginPublishIndex(proxy, reconnected.connection, settings.stateTopic(), "ONLINE")).To(Equal(-1))

		close(releaseSuback)
		Eventually(func() int { return pluginPublishIndex(proxy, reconnected.connection, settings.stateTopic(), "ONLINE") }, 10*time.Second).
			Should(BeNumerically(">", pluginPublishIndex(proxy, reconnected.connection, ncmdTopic, "")))
		AddReportEntry("packet types the plugin wrote on the new connection", fmt.Sprintf("%v", proxy.pluginPacketTypes(reconnected.connection)))
	})
})

// Sparkplug 2.2 p.66 §17.5; 3.0 operational-behavior-host-reordering-param, operational-behavior-host-reordering-start, operational-behavior-host-reordering-rebirth and 1 more. Differs from 3.0 only (SHOULD).
var _ = Describe("IN-SEQ-02: rebirth requests while paho reconnects", Label(specificationLabel), func() {
	It("with QoS 0 discards the request and still counts it in rebirths_requested", func() {
		proxy := newFaultProxy()
		settings := newInputSettings("secondary_active", proxy.url())
		settings.qos = 0
		ncmdTopic := settings.nodeTopic("NCMD", "node1")
		watcher := newObserver(ncmdTopic)
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		queueSequenceGapDuringOutage(input, proxy, settings, watcher)
		Eventually(func() float64 { return input.counter("rebirths_requested") }, 10*time.Second).Should(Equal(1.0))
		Expect(input.counter("sequence_gap_rebirths")).To(Equal(1.0))
		Expect(input.logs.text()).NotTo(ContainSubstring(pluginLogText("Timed out publishing")))

		proxy.refuseConnections(false)
		Eventually(func() int { return input.logs.count(settings.subscribedLog(settings.groupID)) }, 30*time.Second).Should(Equal(2))
		Consistently(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 2*time.Second).Should(BeZero())
	})

	It("with QoS 1 stores the request, logs a timeout after 5 seconds, does not count it in rebirths_requested, and publishes it after the reconnect", func() {
		proxy := newFaultProxy()
		settings := newInputSettings("secondary_active", proxy.url())
		ncmdTopic := settings.nodeTopic("NCMD", "node1")
		watcher := newObserver(ncmdTopic)
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		queueSequenceGapDuringOutage(input, proxy, settings, watcher)
		input.waitForLog(fmt.Sprintf("Timed out publishing sequence-gap rebirth for %s/node1 after 5s", settings.groupID))
		Expect(input.counter("rebirths_requested")).To(BeZero())
		Expect(input.counter("sequence_gap_rebirths")).To(Equal(1.0))

		proxy.refuseConnections(false)
		Eventually(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 30*time.Second).Should(Equal(1))
		Expect(input.counter("rebirths_requested")).To(BeZero())
	})
})

// Sparkplug 2.2 p.66 §17.5; 3.0 no tck-id. Same as 2.2 and 3.0.
var _ = Describe("IN-DATA-03: unknown aliases with a name, and in commands", Label(specificationLabel), func() {
	It("emits a DATA metric with a name and an unknown alias under its name without a rebirth request, and gives an unknown alias in NCMD and DCMD the name alias_<n>", func() {
		settings := newInputSettings("secondary_active", "tcp://"+brokerAddress())
		ncmdTopic := settings.nodeTopic("NCMD", "node1")
		watcher := newObserver(ncmdTopic)
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		edge := connectTestClient(uniqueName("edge"))
		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, longMetric("temperature", 7, 20)))
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(1, longMetric("pressure", 99, 5)))
		named := input.waitForMessageWith("spb_metric_name", "pressure")
		Expect(metadataOf(named, "spb_alias")).To(Equal("99"))

		host := connectTestClient(uniqueName("host"))
		publishTo(host, ncmdTopic, sparkplugPayload(0, longMetric("", 77, 1)))
		publishTo(host, settings.nodeTopic("DCMD", "node1")+"/device1", sparkplugPayload(0, longMetric("", 78, 1)))
		input.waitForMessageWith("spb_metric_name", "alias_77")
		input.waitForMessageWith("spb_metric_name", "alias_78")
		Consistently(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 2*time.Second).Should(BeZero())

		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(2, longMetric("", 98, 5)))
		input.waitForMessageWith("spb_metric_name", "alias_98")
		Eventually(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 10*time.Second).Should(Equal(1))
	})
})

// Sparkplug 2.2 p.47 §15.1.2, p.44 §14.2; 3.0 no tck-id. Differs from 2.2 and 3.0 (SHOULD).
var _ = Describe("IN-DATA-05 note: historical values", Label(specificationLabel), func() {
	It("are emitted with the same UMH metadata as current values and carry spb_is_historical", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		historical := longMetric("archived", 2, 10)
		isHistorical := true
		historical.IsHistorical = &isHistorical
		edge := connectTestClient(uniqueName("edge"))
		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, longMetric("current", 1, 20), historical))

		current := input.waitForMessageWith("spb_metric_name", "current")
		archived := input.waitForMessageWith("spb_metric_name", "archived")
		Expect(metadataOf(archived, "spb_is_historical")).To(Equal("true"))
		_, currentFlagged := current.MetaGet("spb_is_historical")
		Expect(currentFlagged).To(BeFalse(), "spb_is_historical on a metric without the field")
		// equal keys prove nothing when both are empty
		Expect(metadataOf(archived, "umh_conversion_status")).To(Equal("success"))
		Expect(metadataOf(archived, "umh_location_path")).To(Equal("node1"))
		for _, key := range []string{"umh_conversion_status", "umh_data_contract", "umh_location_path"} {
			Expect(metadataOf(archived, key)).To(Equal(metadataOf(current, key)), key)
		}
	})
})

// Sparkplug 2.2 p.12 §6.1; 3.0 topic-structure, topic-structure-namespace-a. Same as 2.2 and 3.0.
var _ = Describe("IN-ID-01: the StateChange path", Label(specificationLabel), func() {
	It("emits a StateChange event for spBv1.0/<group>/STATE/<id> and creates the node state record with seq 0", func() {
		settings := newInputSettings("secondary_active", "tcp://"+brokerAddress())
		watcher := newObserver(settings.nodeTopic("NCMD", "stated"), settings.nodeTopic("NCMD", "unknown"))
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		edge := connectTestClient(uniqueName("edge"))
		publishTo(edge, settings.nodeTopic("STATE", "stated"), []byte("ONLINE"))
		event := input.waitForMessageWith("event_type", "state_change")
		Expect(metadataOf(event, "spb_state")).To(Equal("ONLINE"))
		body, err := event.AsBytes()
		Expect(err).NotTo(HaveOccurred())
		var decoded map[string]any
		Expect(json.Unmarshal(body, &decoded)).To(Succeed())
		Expect(decoded).To(HaveKeyWithValue("event", "StateChange"))

		// seq 1 follows the record's seq 0; a node without a record gets a discovery rebirth request
		publishTo(edge, settings.nodeTopic("NDATA", "stated"), sparkplugPayload(1, longMetric("temperature", 7, 20)))
		publishTo(edge, settings.nodeTopic("NDATA", "unknown"), sparkplugPayload(1, longMetric("temperature", 7, 20)))
		Eventually(func() int { return rebirthRequestsOn(watcher, settings.nodeTopic("NCMD", "unknown")) }, 10*time.Second).Should(Equal(1))
		Consistently(func() int { return rebirthRequestsOn(watcher, settings.nodeTopic("NCMD", "stated")) }, 2*time.Second).Should(BeZero())

		publishTo(edge, settings.nodeTopic("NDATA", "stated"), sparkplugPayload(5, longMetric("temperature", 7, 21)))
		input.waitForLog(fmt.Sprintf("Sequence gap detected for device %s/stated: expected 2, got 5", settings.groupID))
		Eventually(func() int { return rebirthRequestsOn(watcher, settings.nodeTopic("NCMD", "stated")) }, 10*time.Second).Should(Equal(1))
	})
})

// Sparkplug: not covered.
var _ = Describe("IN-UMH-01 note: spb_device_id set by the UMH conversion, and location levels that start with _", Label(specificationLabel), func() {
	It("sets spb_device_id to the edge node ID for node-level metrics", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		edge := connectTestClient(uniqueName("edge"))
		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, longMetric("temperature", 1, 20)))
		nodeLevel := input.waitForMessageWith("spb_metric_name", "temperature")
		Expect(metadataOf(nodeLevel, "spb_device_id")).To(Equal("node1"))
		Expect(metadataOf(nodeLevel, "spb_device_id_sanitized")).To(Equal("node1"))
		Expect(metadataOf(nodeLevel, "umh_conversion_status")).To(Equal("success"))
	})

	It("sets spb_device_id to <edge_node>:<device> when the conversion fails with include_edge_node_in_location", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		settings.topLevel = "  include_edge_node_in_location: true\n"
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		edge := connectTestClient(uniqueName("edge"))
		publishTo(edge, settings.nodeTopic("DBIRTH", "_edge")+"/dev", sparkplugPayload(1, longMetric("pressure", 2, 5)))
		failed := input.waitForMessageWith("spb_metric_name", "pressure")
		Expect(metadataOf(failed, "umh_conversion_status")).To(Equal("failed"))
		Expect(metadataOf(failed, "spb_device_id")).To(Equal("_edge:dev"))
	})

	It("does not fail for a location level after the first that starts with _: that level becomes the data contract", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		settings.topLevel = "  include_edge_node_in_location: true\n"
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog(settings.groupID))

		edge := connectTestClient(uniqueName("edge"))
		publishTo(edge, settings.nodeTopic("DBIRTH", "node1")+"/_dev", sparkplugPayload(1, longMetric("pressure", 2, 5)))
		converted := input.waitForMessageWith("spb_metric_name", "pressure")
		Expect(metadataOf(converted, "umh_conversion_status")).To(Equal("success"))
		Expect(metadataOf(converted, "umh_location_path")).To(Equal("node1"))
		Expect(metadataOf(converted, "umh_data_contract")).To(Equal("_dev"))
		Expect(metadataOf(converted, "umh_virtual_path")).To(Equal("_raw"))
		Expect(metadataOf(converted, "umh_tag_name")).To(Equal("pressure"))
	})
})
