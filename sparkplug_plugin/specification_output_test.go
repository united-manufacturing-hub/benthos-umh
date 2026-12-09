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

// Tests that pin the sparkplug_b output's behavior; each test name starts with its requirement ID.

package sparkplug_plugin_test

import (
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	sparkplugb "github.com/united-manufacturing-hub/benthos-umh/sparkplug_plugin/sparkplugb"
)

type outputSettings struct {
	urls       []string
	clientID   string
	qos        int
	groupID    string
	edgeNodeID string
	deviceID   string
	// topLevel is YAML under sparkplug_b, indented by two spaces
	topLevel string
}

func (s outputSettings) yaml() string {
	return fmt.Sprintf(`sparkplug_b:
  mqtt:
    urls: %s
    client_id: %q
    qos: %d
    connect_timeout: 2s
    keep_alive: 30s
  identity:
    group_id: %q
    edge_node_id: %q
    device_id: %q
%s`, yamlList(s.urls...), s.clientID, s.qos, s.groupID, s.edgeNodeID, s.deviceID, s.topLevel)
}

// newOutputSettings returns settings with a unique client, group and edge node, connected through the given URLs.
func newOutputSettings(urls ...string) outputSettings {
	return outputSettings{
		urls:       urls,
		clientID:   uniqueName("output-"),
		qos:        1,
		groupID:    uniqueName("group"),
		edgeNodeID: uniqueName("edge"),
	}
}

func (s outputSettings) topic(messageType string) string {
	return "spBv1.0/" + s.groupID + "/" + messageType + "/" + s.edgeNodeID
}

func (s outputSettings) deviceTopic(messageType string, device string) string {
	return s.topic(messageType) + "/" + device
}

func tagMessage(locationPath string, tagName string) map[string]string {
	return map[string]string{"location_path": locationPath, "tag_name": tagName}
}

// Sparkplug 2.2 p.30 §10, p.9 §3.7.1; 3.0 operational-behavior-primary-application-state-with-multiple-servers-single-server. Differs from 2.2 and 3.0 (failure, non-default setting).
var _ = Describe("OUT-SESS-01 note: a connect timeout with several brokers leaves a second client with the same client ID", Label(specificationLabel), func() {
	It("makes the broker disconnect one client each time the other connects", func() {
		silent := newSilentListener()
		proxy := newFaultProxy()
		settings := newOutputSettings(silent.url(), proxy.url())
		watcher := newObserver(settings.topic("NBIRTH"))
		output := startOutput(settings.yaml())

		Eventually(func() int { return brokerTakeovers(settings.clientID) }, 40*time.Second, 500*time.Millisecond).
			Should(BeNumerically(">=", 2))
		Expect(connectPackets(proxy, settings.clientID)).To(BeNumerically(">=", 3))
		// a background client's onConnect publishes through s.client, which may already hold the newer, unconnected client
		Eventually(output.logs.text, 30*time.Second, 200*time.Millisecond).
			Should(ContainSubstring("Failed to publish BIRTH message: failed to publish BIRTH message: not Connected"))
		AddReportEntry("NBIRTHs on the broker", len(watcher.onTopic(settings.topic("NBIRTH"))))
		AddReportEntry("broker takeovers", brokerTakeovers(settings.clientID))
		AddReportEntry("CONNECT packets with the client ID", connectPackets(proxy, settings.clientID))
	})
})

// brokerTakeovers counts connections the broker closed because another one arrived with the same client ID (MQTT 3.1.1 §3.1.4).
func brokerTakeovers(clientID string) int {
	takeovers := 0
	for _, line := range strings.Split(brokerContainerLogs(), "\n") {
		if strings.Contains(line, "Client "+clientID+" [") && strings.Contains(line, "disconnected: session taken over") {
			takeovers++
		}
	}
	return takeovers
}

func connectPackets(proxy *faultProxy, clientID string) int {
	connects := 0
	for _, event := range proxy.events() {
		if event.packetType == mqttPacketConnect && event.clientID == clientID {
			connects++
		}
	}
	return connects
}

// Sparkplug 2.2 p.14 §7.1, p.15 §7.1.2, p.22 §8.2, p.23 §8.2; 3.0 principles-birth-certificates-order, message-flow-edge-node-birth-publish-connect, topics-nbirth-topic and 2 more. Differs from 2.2 and 3.0 (timing).
var _ = Describe("OUT-BIRTH-01 note and OUT-BIRTH-03 note: messages before the NBIRTH after a reconnect", Label(specificationLabel), func() {
	It("sends a DDATA that was unacknowledged when the connection dropped again on the new connection, with the seq of the earlier connection", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		ddataTopic := settings.deviceTopic("DDATA", "plant:line1")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		Expect(output.send(tagMessage("plant.line1", "temperature"), `{"value": 1}`)).To(Succeed())

		var swallowed atomic.Bool
		proxy.setPluginRule(func(_ int, head packetHead) pluginAction {
			if head.topic == ddataTopic && swallowed.CompareAndSwap(false, true) {
				return swallowPacket
			}
			return forwardPacket
		})
		inFlight := output.sendInBackground(tagMessage("plant.line1", "temperature"), `{"value": 2}`)
		lost := proxy.waitForEvent("swallowed DDATA", func(event proxyEvent) bool { return event.swallowed })
		Expect(decodeSparkplug(lost.payload).GetSeq()).To(Equal(uint64(3)))
		Consistently(inFlight, 500*time.Millisecond).ShouldNot(Receive())

		// paho completes the waiting token without error when it resends the packet on the new connection (client.go resume, messageids.go claimID)
		proxy.dropConnections()
		Eventually(inFlight, 30*time.Second).Should(Receive(BeNil()))
		resent := proxy.waitForEvent("DDATA on connection 2", func(event proxyEvent) bool {
			return event.connection == 2 && event.fromPlugin && event.topic == ddataTopic
		})
		Expect(resent.duplicate).To(BeTrue())
		Expect(decodeSparkplug(resent.payload).GetSeq()).To(Equal(uint64(3)))
		nbirth := proxy.waitForEvent("NBIRTH on connection 2", func(event proxyEvent) bool {
			return event.connection == 2 && event.fromPlugin && event.topic == settings.topic("NBIRTH")
		})
		reconnectBirth := decodeSparkplug(nbirth.payload)
		Expect(reconnectBirth.Seq).NotTo(BeNil())
		Expect(reconnectBirth.GetSeq()).To(BeZero())
		AddReportEntry("publishes on connection 2", describeEvents(proxy.pluginPublishes(2)))
	})

	It("does not hold back a Write that started before the connection was lost, and blocks a later Write while the NBIRTH of the new connection is unacknowledged", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		nbirthTopic := settings.topic("NBIRTH")
		dbirthTopic := settings.deviceTopic("DBIRTH", "plant:line1")
		ddataTopic := settings.deviceTopic("DDATA", "plant:line1")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)

		// connection 1 loses the Write's DBIRTH and connection 2 the NBIRTH, so the output's NBIRTH flag stays false on connection 2
		proxy.setPluginRule(func(connection int, head packetHead) pluginAction {
			if connection == 1 && head.topic == dbirthTopic {
				return swallowPacket
			}
			if connection == 2 && head.topic == nbirthTopic {
				return swallowPacket
			}
			return forwardPacket
		})
		inFlight := output.sendInBackground(tagMessage("plant.line1", "temperature"), `{"value": 1}`)
		proxy.waitForEvent("DBIRTH swallowed on connection 1", func(event proxyEvent) bool {
			return event.connection == 1 && event.swallowed && event.topic == dbirthTopic
		})
		proxy.dropConnections()

		Eventually(inFlight, 30*time.Second).Should(Receive(BeNil()))
		ddata := proxy.waitForEvent("DDATA on connection 2", func(event proxyEvent) bool {
			return event.connection == 2 && event.fromPlugin && event.topic == ddataTopic
		})
		proxy.waitForEvent("NBIRTH swallowed on connection 2", func(event proxyEvent) bool {
			return event.connection == 2 && event.swallowed && event.topic == nbirthTopic
		})
		watcher.waitForTopic(ddataTopic, 1)
		Expect(watcher.onTopic(nbirthTopic)).To(HaveLen(1))
		AddReportEntry("seq of the DDATA on connection 2", decodeSparkplug(ddata.payload).GetSeq())
		AddReportEntry("publishes on connection 2", describeEvents(proxy.pluginPublishes(2)))

		// onConnect holds the NBIRTH mutex while it waits for the PUBACK, and Write takes that mutex before its 10-second wait
		later := output.sendInBackground(tagMessage("plant.line1", "temperature"), `{"value": 2}`)
		Consistently(later, 15*time.Second).ShouldNot(Receive())
		proxy.setPluginRule(nil)
		proxy.dropConnections()
		Eventually(later, 30*time.Second).Should(Receive(BeNil()))
	})

	It("fails a Write after 10 seconds while paho reconnects", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		proxy.refuseConnections(true)
		proxy.dropConnections()
		Eventually(func() int { return output.logs.count("MQTT connection lost") }, 10*time.Second).Should(BeNumerically(">=", 1))
		started := time.Now()
		Expect(output.send(tagMessage("plant.line1", "temperature"), `{"value": 1}`)).
			To(MatchError(ContainSubstring("timeout waiting for NBIRTH to be published")))
		Expect(time.Since(started)).To(BeNumerically("~", 10*time.Second, time.Second))
	})
})

func indexOfTopic(topics []string, topic string) int {
	for index, candidate := range topics {
		if candidate == topic {
			return index
		}
	}
	return -1
}

func lastIndexOfTopic(topics []string, topic string) int {
	last := -1
	for index, candidate := range topics {
		if candidate == topic {
			last = index
		}
	}
	return last
}

// stopReadingAtLargePublish makes the proxy stop reading when the plugin starts a PUBLISH of blockingValueSize on topic.
func stopReadingAtLargePublish(proxy *faultProxy, topic string) {
	proxy.setPluginRule(func(_ int, head packetHead) pluginAction {
		if head.topic == topic && head.remainingLength > 1<<20 {
			return stopReadingConnection
		}
		return forwardPacket
	})
}

// failLargePublish blocks a DATA publish and drops the connection; beforeDrop waits for what must reach the broker, because the drop discards unforwarded bytes.
func failLargePublish(output *outputUnderTest, proxy *faultProxy, dataTopic string, metadata map[string]string, beforeDrop func()) {
	stopReadingAtLargePublish(proxy, dataTopic)
	connections := proxy.connectionCount()
	failed := output.sendInBackground(metadata, `{"value": "`+bigString(blockingValueSize)+`"}`)
	Eventually(proxy.stopReading, 60*time.Second).
		Should(Receive(), "could not set the test up: the proxy never stopped reading at the large publish on %s", dataTopic)
	proxy.setPluginRule(nil)
	if beforeDrop != nil {
		beforeDrop()
	}
	proxy.dropConnections()
	var writeError error
	Eventually(failed, 30*time.Second).Should(Receive(&writeError))
	Expect(writeError).To(MatchError(ContainSubstring("failed to publish DATA message")))
	Eventually(proxy.connectionCount, 30*time.Second).Should(BeNumerically(">", connections))
}

// Sparkplug 2.2 p.58 §16.1, p.59 §16.2; 3.0 operational-behavior-data-publish-nbirth-values, operational-behavior-data-publish-dbirth-values. Differs from 2.2 and 3.0 (non-default setting).
var _ = Describe("OUT-BIRTH-13 note: a value whose publish failed", Label(specificationLabel), func() {
	It("is used in later births", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		settings.qos = 0
		settings.topLevel = `  metrics:
    - name: setpoint
      alias: 10
      type: string
      value_from: value
  behavior:
    retain_last_values: true
`
		nbirthTopic := settings.topic("NBIRTH")
		ndataTopic := settings.topic("NDATA")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		Expect(output.send(nil, `{"value": "first"}`)).To(Succeed())
		watcher.waitForTopic(ndataTopic, 1)

		failLargePublish(output, proxy, ndataTopic, nil, nil)

		reconnectBirth := decodeSparkplug(watcher.waitForTopic(nbirthTopic, 2)[1].Payload)
		Expect(metricNamed(reconnectBirth, "setpoint").GetStringValue()).To(HaveLen(blockingValueSize))
		Expect(watcher.onTopic(ndataTopic)).To(HaveLen(1))
	})
})

// Sparkplug 2.2 p.58 §16.1, p.66 §17.5, p.59 §16.2; 3.0 operational-behavior-data-commands-rebirth-action-2, operational-behavior-data-publish-dbirth. Differs from 2.2 and 3.0 (failure).
var _ = Describe("OUT-CMD-04 note: the rebirth DBIRTH after a failed DATA publish", Label(specificationLabel), func() {
	It("leaves out a metric without a last value when another metric of the device has one, and lists every metric with nil when none has one", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		settings.qos = 0
		nbirthTopic := settings.topic("NBIRTH")
		lineOneBirth := settings.deviceTopic("DBIRTH", "plant:line1")
		lineTwoBirth := settings.deviceTopic("DBIRTH", "plant:line2")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		Expect(output.send(tagMessage("plant.line1", "kept"), `{"value": 1}`)).To(Succeed())

		failLargePublish(output, proxy, settings.deviceTopic("DDATA", "plant:line1"), tagMessage("plant.line1", "lost"),
			func() { watcher.waitForTopic(lineOneBirth, 2) })
		watcher.waitForTopic(nbirthTopic, 2)
		failLargePublish(output, proxy, settings.deviceTopic("DDATA", "plant:line2"), tagMessage("plant.line2", "only"),
			func() { watcher.waitForTopic(lineTwoBirth, 1) })
		watcher.waitForTopic(nbirthTopic, 3)
		Expect(metricNames(decodeSparkplug(watcher.onTopic(lineOneBirth)[1].Payload))).To(ConsistOf("kept", "lost"))

		host := connectTestClient(uniqueName("host"))
		publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())

		lineOneRebirth := decodeSparkplug(watcher.waitForTopic(lineOneBirth, 3)[2].Payload)
		Expect(metricNames(lineOneRebirth)).To(ConsistOf("kept"))
		lineTwoRebirth := decodeSparkplug(watcher.waitForTopic(lineTwoBirth, 2)[1].Payload)
		Expect(metricNames(lineTwoRebirth)).To(ConsistOf("only"))
		Expect(metricNamed(lineTwoRebirth, "only").GetStringValue()).To(Equal("<nil>"))
	})
})

// Sparkplug 2.2 no rule; 3.0 operational-behavior-data-commands-rebirth-action-1. Differs from 3.0 only (timing).
var _ = Describe("OUT-CMD-05: DATA while a rebirth request is handled", Label(specificationLabel), func() {
	It("publishes a DDATA between the rebirth NBIRTH and the rebirth DBIRTH", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		nbirthTopic := settings.topic("NBIRTH")
		dbirthTopic := settings.deviceTopic("DBIRTH", "plant:line1")
		ddataTopic := settings.deviceTopic("DDATA", "plant:line1")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		Expect(output.send(tagMessage("plant.line1", "temperature"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(ddataTopic, 1)

		// the rebirth handler waits for the PUBACK of its NBIRTH before it publishes the DBIRTHs
		releaseRebirth := make(chan struct{})
		held := outSessionHoldPubacks(proxy, nbirthTopic, releaseRebirth)
		host := connectTestClient(uniqueName("host"))
		publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())
		watcher.waitForTopic(nbirthTopic, 2)
		outSessionExpectHeld(held, "rebirth NBIRTH")

		Expect(output.send(tagMessage("plant.line1", "temperature"), `{"value": 2}`)).To(Succeed())
		watcher.waitForTopic(ddataTopic, 2)
		Expect(watcher.onTopic(dbirthTopic)).To(HaveLen(1))

		close(releaseRebirth)
		watcher.waitForTopic(dbirthTopic, 2)
		topics := watcher.topics()
		Expect(lastIndexOfTopic(topics, nbirthTopic)).To(BeNumerically("<", lastIndexOfTopic(topics, ddataTopic)))
		Expect(lastIndexOfTopic(topics, ddataTopic)).To(BeNumerically("<", lastIndexOfTopic(topics, dbirthTopic)))
	})
})

// Sparkplug 2.2 p.47 §15.1.2; 3.0 payloads-alias-uniqueness. Differs from 2.2 and 3.0.
var _ = Describe("OUT-ALIAS-01: a configured alias of -1 makes the next dynamic alias 0", Label(specificationLabel), func() {
	It("gives the first dynamic metric alias 0, which bdSeq also has", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = `  metrics:
    - name: configured
      alias: -1
      type: int64
      value_from: value
`
		device := "plant:line1"
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())

		nbirth := decodeSparkplug(watcher.waitForTopic(settings.topic("NBIRTH"), 1)[0].Payload)
		Expect(outSessionAlias(metricNamed(nbirth, "bdSeq"))).To(BeZero())
		Expect(outSessionAlias(metricNamed(nbirth, "configured"))).To(Equal(uint64(math.MaxUint64)))

		Expect(output.send(tagMessage("plant.line1", "dynamic"), `{"value": 5}`)).To(Succeed())
		dbirth := decodeSparkplug(watcher.waitForTopic(settings.deviceTopic("DBIRTH", device), 1)[0].Payload)
		Expect(outSessionAlias(metricNamed(dbirth, "dynamic"))).To(BeZero())
		ddata := decodeSparkplug(watcher.waitForTopic(settings.deviceTopic("DDATA", device), 1)[0].Payload)
		Expect(ddata.Metrics).To(HaveLen(1))
		Expect(outSessionAlias(ddata.Metrics[0])).To(BeZero())
	})
})

// outSessionAlias fails when the metric or its alias is missing, because GetAlias reads both as alias 0.
func outSessionAlias(metric *sparkplugb.Payload_Metric) uint64 {
	Expect(metric).NotTo(BeNil(), "metric")
	Expect(metric.Alias).NotTo(BeNil(), "alias of metric %q", metric.GetName())
	return metric.GetAlias()
}

// Sparkplug 2.2 p.12 §6.1.2, p.13 §6.1.4, p.10 §4.1; 3.0 intro-group-id-chars, intro-edge-node-id-chars, intro-device-id-chars and 3 more. Differs from 2.2 and 3.0.
var _ = Describe("OUT-ID-02 note: an empty group ID", Label(specificationLabel), func() {
	It("publishes on topics with an empty group level", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.groupID = ""
		watcher := newObserver("spBv1.0/+/+/" + settings.edgeNodeID + "/#")
		output := startOutput(settings.yaml())

		watcher.waitForTopic("spBv1.0//NBIRTH/"+settings.edgeNodeID, 1)
		Expect(output.send(tagMessage("plant.line1", "temperature"), `{"value": 21}`)).To(Succeed())
		watcher.waitForTopic("spBv1.0//DBIRTH/"+settings.edgeNodeID+"/plant:line1", 1)
		watcher.waitForTopic("spBv1.0//DDATA/"+settings.edgeNodeID+"/plant:line1", 1)
		output.stop()
		watcher.waitForTopic("spBv1.0//NDEATH/"+settings.edgeNodeID, 1)
	})
})

// Sparkplug 2.2 p.58 §16.1, p.28 §9.1; 3.0 topics-nbirth-metric-reqs, operational-behavior-data-publish-nbirth. Same as 2.2 and 3.0.
var _ = Describe("OUT-BIRTH-07 note: the output's own rebirth for new node-level metrics", Label(specificationLabel), func() {
	const ownRebirthLog = "Triggering rebirth sequence due to new metrics"

	It("is not reached by node-level, dropped or new device metrics without identity.device_id", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = `  metrics:
    - name: configured
      alias: 10
      type: int64
      value_from: value
`
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(nil, `{"value": 1}`)).To(Succeed())
		Expect(output.send(map[string]string{"tag_name": "without_location"}, `{"value": 2}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line1", "first"), `{"value": 3}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line1", "second"), `{"value": 4}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line2", "third"), `{"value": 5}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "plant:line2"), 1)

		Expect(watcher.onTopic(settings.topic("NDATA"))).To(HaveLen(1))
		Expect(watcher.onTopic(settings.topic("NBIRTH"))).To(HaveLen(1))
		Expect(watcher.onTopic(settings.deviceTopic("DBIRTH", "plant:line1"))).To(HaveLen(2))
		Expect(output.logs.text()).NotTo(ContainSubstring(pluginLogText(ownRebirthLog)))
	})

	It("is not reached by a new metric with identity.device_id", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.deviceID = "static"
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.deviceTopic("DBIRTH", "static"), 1)

		Expect(output.send(tagMessage("plant.line1", "first"), `{"value": 3}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line1", "second"), `{"value": 4}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "static"), 2)

		Expect(watcher.onTopic(settings.topic("NBIRTH"))).To(BeEmpty())
		Expect(watcher.onTopic(settings.deviceTopic("DBIRTH", "static"))).To(HaveLen(3))
		Expect(output.logs.text()).NotTo(ContainSubstring(pluginLogText(ownRebirthLog)))
	})
})
