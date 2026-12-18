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

// Tests of the sparkplug_b output against OUT-SESS, OUT-STATE, OUT-DEATH and OUT-CMD, with a relay that keeps whole CONNECT and SUBSCRIBE packets.

package sparkplug_plugin_test

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	sparkplugb "github.com/united-manufacturing-hub/benthos-umh/sparkplug_plugin/sparkplugb"
)

const outSessionPacketDisconnect byte = 14

// --- Recording relay -------------------------------------------------------

type outSessionPacket struct {
	connection int
	at         time.Time
	packet     mqttPacket
}

// outSessionRelay forwards each plugin connection to target and records every packet the plugin writes, with the time it was read.
type outSessionRelay struct {
	listener net.Listener
	target   string

	mu          sync.Mutex
	connections []*proxiedConnection
	refusing    bool
	recorded    []outSessionPacket
}

func newOutSessionRelay(target string) *outSessionRelay {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	relay := &outSessionRelay{listener: listener, target: target}
	go relay.accept()
	DeferCleanup(relay.shutdown)
	return relay
}

func (r *outSessionRelay) url() string {
	return "tcp://" + r.listener.Addr().String()
}

func (r *outSessionRelay) shutdown() {
	r.refuseConnections(true)
	_ = r.listener.Close()
	r.dropConnections()
}

func (r *outSessionRelay) accept() {
	for {
		plugin, err := r.listener.Accept()
		if err != nil {
			return
		}
		r.mu.Lock()
		refusing := r.refusing
		r.mu.Unlock()
		if refusing {
			_ = plugin.Close()
			continue
		}
		broker, err := net.Dial("tcp", r.target)
		if err != nil {
			_ = plugin.Close()
			r.failSetup(err)
			continue
		}
		connection, added := r.addConnection(plugin, broker)
		if !added {
			connection.close()
			continue
		}
		go r.forwardFromPlugin(connection)
		go r.forwardFromBroker(connection)
	}
}

// addConnection checks refusing under the lock that appends, so shutdown cannot miss a connection accepted while it runs.
func (r *outSessionRelay) addConnection(plugin net.Conn, broker net.Conn) (*proxiedConnection, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	connection := &proxiedConnection{
		index:  len(r.connections) + 1,
		plugin: plugin,
		broker: broker,
		closed: make(chan struct{}),
	}
	if r.refusing {
		return connection, false
	}
	r.connections = append(r.connections, connection)
	return connection, true
}

// failSetup reports nothing after shutdown, when the spec has already ended.
func (r *outSessionRelay) failSetup(dialError error) {
	r.mu.Lock()
	refusing := r.refusing
	r.mu.Unlock()
	if refusing {
		return
	}
	defer GinkgoRecover()
	Fail(fmt.Sprintf("could not set the test up: the relay could not reach %s: %v", r.target, dialError))
}

func (r *outSessionRelay) forwardFromPlugin(connection *proxiedConnection) {
	defer connection.close()
	for {
		head, consumed, err := readPacketHead(connection.plugin)
		if err != nil {
			return
		}
		packet, err := readPacketRest(connection.plugin, head, consumed)
		if err != nil {
			return
		}
		r.mu.Lock()
		r.recorded = append(r.recorded, outSessionPacket{connection: connection.index, at: time.Now(), packet: packet})
		r.mu.Unlock()
		if _, err := connection.broker.Write(packet.raw); err != nil {
			return
		}
	}
}

func (r *outSessionRelay) forwardFromBroker(connection *proxiedConnection) {
	defer connection.close()
	_, _ = io.Copy(connection.plugin, connection.broker)
}

func (r *outSessionRelay) refuseConnections(refuse bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refusing = refuse
}

// dropConnections closes both sides without an MQTT DISCONNECT, so the broker publishes the Will.
func (r *outSessionRelay) dropConnections() {
	r.mu.Lock()
	connections := append([]*proxiedConnection(nil), r.connections...)
	r.mu.Unlock()
	for _, connection := range connections {
		connection.close()
	}
}

func (r *outSessionRelay) connectionCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.connections)
}

// packetsOfType lists the plugin's packets of one type on every connection, in the order the relay read them.
func (r *outSessionRelay) packetsOfType(packetType byte) []outSessionPacket {
	r.mu.Lock()
	defer r.mu.Unlock()
	var matching []outSessionPacket
	for _, recorded := range r.recorded {
		if recorded.packet.head.packetType == packetType {
			matching = append(matching, recorded)
		}
	}
	return matching
}

func (r *outSessionRelay) all() []outSessionPacket {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]outSessionPacket(nil), r.recorded...)
}

func (r *outSessionRelay) waitForPacket(description string, match func(outSessionPacket) bool) outSessionPacket {
	var found outSessionPacket
	Eventually(func() bool {
		for _, recorded := range r.all() {
			if match(recorded) {
				found = recorded
				return true
			}
		}
		return false
	}, 30*time.Second, 10*time.Millisecond).Should(BeTrue(), description)
	return found
}

func (r *outSessionRelay) waitForConnect(connection int) outSessionConnect {
	recorded := r.waitForPacket(fmt.Sprintf("CONNECT on connection %d", connection), func(candidate outSessionPacket) bool {
		return candidate.connection == connection && candidate.packet.head.packetType == mqttPacketConnect
	})
	return outSessionParseConnect(recorded.packet)
}

func (r *outSessionRelay) waitForPublish(connection int, topic string) outSessionPacket {
	return r.waitForPacket(fmt.Sprintf("PUBLISH on %s on connection %d", topic, connection), func(candidate outSessionPacket) bool {
		return candidate.connection == connection && candidate.packet.head.packetType == mqttPacketPublish && candidate.packet.head.topic == topic
	})
}

// waitForDisconnect waits for the plugin's DISCONNECT, which it writes last, so every earlier packet is recorded.
func (r *outSessionRelay) waitForDisconnect() outSessionPacket {
	return r.waitForPacket("DISCONNECT", func(candidate outSessionPacket) bool {
		return candidate.packet.head.packetType == outSessionPacketDisconnect
	})
}

// publishTopics lists the topic of every PUBLISH the plugin wrote, in the order the relay read them.
func (r *outSessionRelay) publishTopics() []string {
	var topics []string
	for _, recorded := range r.packetsOfType(mqttPacketPublish) {
		topics = append(topics, recorded.packet.head.topic)
	}
	return topics
}

// subscriptions lists the topic filters and QoS of every SUBSCRIBE the plugin wrote on a connection.
func (r *outSessionRelay) subscriptions(connection int) []outSessionSubscription {
	var subscriptions []outSessionSubscription
	for _, recorded := range r.packetsOfType(mqttPacketSubscribe) {
		if recorded.connection == connection {
			subscriptions = append(subscriptions, outSessionParseSubscribe(recorded.packet)...)
		}
	}
	return subscriptions
}

// --- MQTT packet fields ----------------------------------------------------

type outSessionConnect struct {
	clientID     string
	cleanSession bool
	willFlag     bool
	willQoS      byte
	willRetain   bool
	willTopic    string
	willPayload  []byte
}

type outSessionSubscription struct {
	filter string
	qos    byte
}

func outSessionPacketBody(packet mqttPacket) []byte {
	return packet.raw[len(packet.raw)-packet.head.remainingLength:]
}

// outSessionReadField reads a length-prefixed field (MQTT 3.1.1 §1.5.3) and returns it with the offset after it.
func outSessionReadField(body []byte, offset int) ([]byte, int) {
	length := int(binary.BigEndian.Uint16(body[offset : offset+2]))
	start := offset + 2
	return body[start : start+length], start + length
}

// outSessionParseConnect reads the fields of a CONNECT (MQTT 3.1.1 §3.1).
func outSessionParseConnect(packet mqttPacket) outSessionConnect {
	body := outSessionPacketBody(packet)
	protocolNameLength := int(binary.BigEndian.Uint16(body[:2]))
	flags := body[2+protocolNameLength+1]
	// protocol name, protocol level, connect flags, keep alive
	offset := 2 + protocolNameLength + 1 + 1 + 2
	clientID, offset := outSessionReadField(body, offset)
	connect := outSessionConnect{
		clientID:     string(clientID),
		cleanSession: flags&0x02 != 0,
		willFlag:     flags&0x04 != 0,
		willQoS:      (flags >> 3) & 0x03,
		willRetain:   flags&0x20 != 0,
	}
	if !connect.willFlag {
		return connect
	}
	willTopic, offset := outSessionReadField(body, offset)
	willPayload, _ := outSessionReadField(body, offset)
	connect.willTopic = string(willTopic)
	connect.willPayload = append([]byte(nil), willPayload...)
	return connect
}

// outSessionParseSubscribe reads the topic filters of a SUBSCRIBE (MQTT 3.1.1 §3.8).
func outSessionParseSubscribe(packet mqttPacket) []outSessionSubscription {
	body := outSessionPacketBody(packet)
	var subscriptions []outSessionSubscription
	offset := 2 // packet identifier
	for offset < len(body) {
		filter, next := outSessionReadField(body, offset)
		subscriptions = append(subscriptions, outSessionSubscription{filter: string(filter), qos: body[next]})
		offset = next + 1
	}
	return subscriptions
}

func outSessionPublishQoS(packet mqttPacket) byte {
	return (packet.head.flags >> 1) & 0x03
}

func outSessionPublishRetained(packet mqttPacket) bool {
	return packet.head.flags&0x01 != 0
}

// --- Settings and payloads -------------------------------------------------

// outSessionYAML adds lines under sparkplug_b.mqtt, indented by four spaces.
func outSessionYAML(settings outputSettings, mqttLines string) string {
	const anchor = "    keep_alive: 30s\n"
	return strings.Replace(settings.yaml(), anchor, anchor+mqttLines, 1)
}

// outSessionYAMLWithout removes one line of the YAML, so the plugin uses that field's default.
func outSessionYAMLWithout(yaml string, line string) string {
	Expect(yaml).To(ContainSubstring(line))
	return strings.Replace(yaml, line, "", 1)
}

// outSessionBdSeq fails when bdSeq carries no Int64 or UInt64 value, because GetLongValue reads a missing value as 0.
func outSessionBdSeq(payload *sparkplugb.Payload) uint64 {
	metric := metricNamed(payload, "bdSeq")
	Expect(metric).NotTo(BeNil(), "bdSeq metric")
	Expect(metric.GetValue()).To(BeAssignableToTypeOf(&sparkplugb.Payload_Metric_LongValue{}), "bdSeq value")
	return metric.GetLongValue()
}

// outSessionHoldPubacks holds every PUBACK for a PUBLISH on topic until release closes, and records whether it held one.
func outSessionHoldPubacks(proxy *faultProxy, topic string, release <-chan struct{}) *atomic.Bool {
	held := &atomic.Bool{}
	proxy.setBrokerRule(func(connection int, packet mqttPacket) (<-chan struct{}, []byte) {
		if packet.head.packetType != mqttPacketPuback {
			return nil, nil
		}
		if proxy.pluginPublishTopic(connection, packet.packetID) != topic {
			return nil, nil
		}
		held.Store(true)
		return release, nil
	})
	return held
}

// outSessionExpectHeld declines the spec when no PUBACK was held, so it does not measure the case without the fault.
func outSessionExpectHeld(held *atomic.Bool, what string) {
	Eventually(held.Load, 30*time.Second, 10*time.Millisecond).
		Should(BeTrue(), "could not set the test up: the proxy never held the PUBACK of the %s", what)
}

func outSessionBooleanMetric(name string, alias uint64, hasAlias bool, value bool) *sparkplugb.Payload_Metric {
	datatype := uint32(11) // Boolean
	metric := &sparkplugb.Payload_Metric{
		Datatype: &datatype,
		Value:    &sparkplugb.Payload_Metric_BooleanValue{BooleanValue: value},
	}
	if name != "" {
		metric.Name = &name
	}
	if hasAlias {
		metric.Alias = &alias
	}
	return metric
}

func outSessionStringMetric(name string, value string) *sparkplugb.Payload_Metric {
	datatype := uint32(12) // String
	return &sparkplugb.Payload_Metric{
		Name:     &name,
		Datatype: &datatype,
		Value:    &sparkplugb.Payload_Metric_StringValue{StringValue: value},
	}
}

func outSessionMillisecondsNow() uint64 {
	return uint64(time.Now().UnixMilli())
}

// --- OUT-SESS ---------------------------------------------------------------

// Sparkplug 2.2 p.15 §7.1.1, p.22-23 §8.2, p.32 §11; 3.0 message-flow-edge-node-birth-publish-will-message, message-flow-edge-node-birth-publish-will-message-topic, message-flow-edge-node-birth-publish-will-message-payload and 2 more. Same as 2.2 and 3.0.
var _ = Describe("OUT-SESS-02: the NDEATH Will holds the bdSeq metric", Label(specificationLabel), func() {
	It("registers a Will on the NDEATH topic with a protobuf bdSeq payload, which the broker publishes when the connection drops", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		nbirthTopic := settings.topic("NBIRTH")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)

		connect := relay.waitForConnect(1)
		Expect(connect.willFlag).To(BeTrue())
		Expect(connect.willTopic).To(Equal(settings.topic("NDEATH")))
		will := decodeSparkplug(connect.willPayload)
		Expect(metricNames(will)).To(Equal([]string{"bdSeq"}))
		Expect(outSessionBdSeq(will)).To(BeZero())

		relay.refuseConnections(true)
		relay.dropConnections()
		published := watcher.waitForTopic(settings.topic("NDEATH"), 1)
		Expect(published[0].Payload).To(Equal(connect.willPayload))

		relay.refuseConnections(false)
		watcher.waitForTopic(nbirthTopic, 2)
	})
})

// Sparkplug 2.2 p.15 §7.1.1; 3.0 message-flow-edge-node-birth-publish-will-message-topic, topics-ndeath-topic. Differs from 2.2 and 3.0 (non-default setting).
var _ = Describe("OUT-SESS-03: with identity.device_id the Will is a DDEATH", Label(specificationLabel), func() {
	It("registers the Will on the DDEATH topic of the configured device", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		settings.deviceID = "static"
		dbirthTopic := settings.deviceTopic("DBIRTH", "static")
		ddeathTopic := settings.deviceTopic("DDEATH", "static")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		startOutput(settings.yaml())
		watcher.waitForTopic(dbirthTopic, 1)

		connect := relay.waitForConnect(1)
		Expect(connect.willFlag).To(BeTrue())
		Expect(connect.willTopic).To(Equal(ddeathTopic))
		Expect(outSessionBdSeq(decodeSparkplug(connect.willPayload))).To(BeZero())

		relay.refuseConnections(true)
		relay.dropConnections()
		published := watcher.waitForTopic(ddeathTopic, 1)
		Expect(published[0].Payload).To(Equal(connect.willPayload))
		Expect(watcher.onTopic(settings.topic("NDEATH"))).To(BeEmpty())

		relay.refuseConnections(false)
		watcher.waitForTopic(dbirthTopic, 2)
	})
})

// Sparkplug 2.2 no rule; 3.0 message-flow-edge-node-birth-publish-will-message-qos, message-flow-edge-node-birth-publish-will-message-will-retained, payloads-ndeath-will-message-qos and 1 more. Differs from 3.0 only.
var _ = Describe("OUT-SESS-04: the Will QoS and retain flag", Label(specificationLabel), func() {
	It("uses QoS 1 by default and retain true, and the broker keeps the Will as a retained message", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		nbirthTopic := settings.topic("NBIRTH")
		ndeathTopic := settings.topic("NDEATH")
		watcher := newObserver(nbirthTopic, ndeathTopic)
		startOutput(outSessionYAMLWithout(settings.yaml(), "    qos: 1\n"))
		watcher.waitForTopic(nbirthTopic, 1)

		connect := relay.waitForConnect(1)
		Expect(connect.willQoS).To(Equal(byte(1)))
		Expect(connect.willRetain).To(BeTrue())

		relay.refuseConnections(true)
		relay.dropConnections()
		watcher.waitForTopic(ndeathTopic, 1)
		late := newObserver(ndeathTopic)
		retained := late.waitForTopic(ndeathTopic, 1)[0]
		Expect(retained.Retained).To(BeTrue())
		Expect(retained.Payload).To(Equal(connect.willPayload))

		relay.refuseConnections(false)
		watcher.waitForTopic(nbirthTopic, 2)
	})

	for _, configured := range []byte{0, 2} {
		It(fmt.Sprintf("uses the configured mqtt.qos %d for the Will", configured), func() {
			relay := newOutSessionRelay(brokerAddress())
			settings := newOutputSettings(relay.url())
			settings.qos = int(configured)
			watcher := newObserver(settings.topic("NBIRTH"))
			startOutput(settings.yaml())
			watcher.waitForTopic(settings.topic("NBIRTH"), 1)

			connect := relay.waitForConnect(1)
			Expect(connect.willQoS).To(Equal(configured))
			Expect(connect.willRetain).To(BeTrue())
		})
	}
})

// Sparkplug 2.2 p.58 §16.1; 3.0 topics-nbirth-bdseq-increment. Differs from 2.2 and 3.0 (SHOULD in 2.2).
var _ = Describe("OUT-SESS-05: bdSeq starts at 0 every time the output starts", Label(specificationLabel), func() {
	It("starts a new output instance with bdSeq 0 after the previous one reached bdSeq 1", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		nbirthTopic := settings.topic("NBIRTH")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		host := connectTestClient(uniqueName("host"))

		first := startOutput(settings.yaml())
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(nbirthTopic, 1)[0].Payload))).To(BeZero())
		publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(nbirthTopic, 2)[1].Payload))).To(Equal(uint64(1)))
		first.stop()
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(settings.topic("NDEATH"), 1)[0].Payload))).To(Equal(uint64(1)))

		startOutput(settings.yaml())
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(nbirthTopic, 3)[2].Payload))).To(BeZero())
		Expect(outSessionBdSeq(decodeSparkplug(relay.waitForConnect(2).willPayload))).To(BeZero())
	})
})

// Sparkplug 2.2 p.58 §16.1; 3.0 topics-nbirth-bdseq-increment. Differs from 2.2 and 3.0 (SHOULD in 2.2).
var _ = Describe("OUT-SESS-06: bdSeq stays the same when the client reconnects", Label(specificationLabel), func() {
	It("sends the same Will and the same bdSeq on every automatic reconnect", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		nbirthTopic := settings.topic("NBIRTH")
		watcher := newObserver(nbirthTopic)
		startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		firstWill := relay.waitForConnect(1).willPayload
		Expect(outSessionBdSeq(decodeSparkplug(firstWill))).To(BeZero())

		for connection := 2; connection <= 3; connection++ {
			relay.dropConnections()
			Expect(relay.waitForConnect(connection).willPayload).To(Equal(firstWill))
			birth := decodeSparkplug(watcher.waitForTopic(nbirthTopic, connection)[connection-1].Payload)
			Expect(outSessionBdSeq(birth)).To(BeZero())
		}
	})
})

// Sparkplug 2.2 p.58 §16.1; 3.0 topics-nbirth-bdseq-matching, payloads-nbirth-bdseq-repeat, operational-behavior-data-commands-rebirth-action-3 and 1 more. Differs from 2.2 and 3.0 (SHOULD in 2.2).
var _ = Describe("OUT-SESS-07: a rebirth request increments bdSeq, and the Will keeps the old value", Label(specificationLabel), func() {
	It("publishes NBIRTHs with bdSeq 1 after a rebirth request, also after a reconnect, while the Will keeps bdSeq 0", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		nbirthTopic := settings.topic("NBIRTH")
		ndeathTopic := settings.topic("NDEATH")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		host := connectTestClient(uniqueName("host"))

		publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(nbirthTopic, 2)[1].Payload))).To(Equal(uint64(1)))

		relay.dropConnections()
		Expect(outSessionBdSeq(decodeSparkplug(relay.waitForConnect(2).willPayload))).To(BeZero())
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(nbirthTopic, 3)[2].Payload))).To(Equal(uint64(1)))

		relay.refuseConnections(true)
		relay.dropConnections()
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(ndeathTopic, 1)[0].Payload))).To(BeZero())

		relay.refuseConnections(false)
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(nbirthTopic, 4)[3].Payload))).To(Equal(uint64(1)))
	})
})

// Sparkplug 2.2 p.61 §17.1, p.67 §17.7; 3.0 no tck-id. Differs from 3.0 only.
var _ = Describe("OUT-SESS-08: the bdSeq metric has datatype UInt64", Label(specificationLabel), func() {
	It("uses datatype 8 in the NBIRTH, the Will and the NDEATH published on shutdown", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())

		nbirth := decodeSparkplug(watcher.waitForTopic(settings.topic("NBIRTH"), 1)[0].Payload)
		Expect(metricNamed(nbirth, "bdSeq").GetDatatype()).To(Equal(uint32(8)))
		will := decodeSparkplug(relay.waitForConnect(1).willPayload)
		Expect(metricNamed(will, "bdSeq").GetDatatype()).To(Equal(uint32(8)))

		// read the plugin's NDEATH, because the broker's Will for a missing NDEATH has the same datatype
		output.stop()
		ndeath := decodeSparkplug(relay.waitForPublish(1, settings.topic("NDEATH")).packet.payload)
		Expect(metricNamed(ndeath, "bdSeq").GetDatatype()).To(Equal(uint32(8)))
	})
})

// Sparkplug 2.2 no rule; 3.0 principles-persistence-clean-session-311. Differs from 3.0 only (non-default setting).
var _ = Describe("OUT-SESS-09: the clean session flag", Label(specificationLabel), func() {
	It("connects with clean session true by default", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		watcher := newObserver(settings.topic("NBIRTH"))
		startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(relay.waitForConnect(1).cleanSession).To(BeTrue())
		Expect(brokerContainerLogs()).To(MatchRegexp(` as %s \(p4, c1, k30\)`, settings.clientID))
	})

	It("connects with clean session false when mqtt.clean_session is false", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		watcher := newObserver(settings.topic("NBIRTH"))
		startOutput(outSessionYAML(settings, "    clean_session: false\n"))
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(relay.waitForConnect(1).cleanSession).To(BeFalse())
		Expect(brokerContainerLogs()).To(MatchRegexp(` as %s \(p4, c0, k30\)`, settings.clientID))
	})
})

// Sparkplug 2.2 p.58 §16.1; 3.0 no tck-id. Differs from 3.0 only.
var _ = Describe("OUT-SESS-10: bdSeq has no upper limit", Label(specificationLabel), func() {
	It("sets bdSeq to 256 on the 256th rebirth request", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		nbirthTopic := settings.topic("NBIRTH")
		watcher := newObserver(nbirthTopic, settings.topic("NDEATH"))
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		host := connectTestClient(uniqueName("host"))

		// one request at a time: the handler waits for its NBIRTH PUBACK inside the paho handler, and a second NCMD then stops it (P-51)
		for request := 1; request <= 256; request++ {
			publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())
			watcher.waitForTopic(nbirthTopic, request+1)
			Eventually(func() int { return output.logs.count("Completed rebirth") }, 10*time.Second, 5*time.Millisecond).
				Should(Equal(request))
		}
		births := watcher.onTopic(nbirthTopic)
		Expect(outSessionBdSeq(decodeSparkplug(births[255].Payload))).To(Equal(uint64(255)))
		Expect(outSessionBdSeq(decodeSparkplug(births[256].Payload))).To(Equal(uint64(256)))

		output.stop()
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(settings.topic("NDEATH"), 1)[0].Payload))).To(Equal(uint64(256)))
	})
})

// Sparkplug 2.2 p.9 §3.7.1; 3.0 no tck-id. Differs from 2.2 and 3.0.
var _ = Describe("OUT-SESS-11: the MQTT client ID", Label(specificationLabel), func() {
	It("connects with the client ID benthos-sparkplug-output by default", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		watcher := newObserver(settings.topic("NBIRTH"))
		startOutput(outSessionYAMLWithout(settings.yaml(), fmt.Sprintf("    client_id: %q\n", settings.clientID)))
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(relay.waitForConnect(1).clientID).To(Equal("benthos-sparkplug-output"))
	})

	It("uses the configured client ID unchanged, so two outputs with the same ID take each other's session over", func() {
		relay := newOutSessionRelay(brokerAddress())
		first := newOutputSettings(relay.url())
		second := newOutputSettings(relay.url())
		second.clientID = first.clientID
		watcher := newObserver(first.topic("NBIRTH"), second.topic("NBIRTH"))
		startOutput(first.yaml())
		watcher.waitForTopic(first.topic("NBIRTH"), 1)
		startOutput(second.yaml())
		watcher.waitForTopic(second.topic("NBIRTH"), 1)

		Expect(relay.waitForConnect(1).clientID).To(Equal(first.clientID))
		Expect(relay.waitForConnect(2).clientID).To(Equal(first.clientID))
		Eventually(func() int { return brokerTakeovers(first.clientID) }, 10*time.Second, 200*time.Millisecond).
			Should(BeNumerically(">=", 1))
		AddReportEntry("broker takeovers", brokerTakeovers(first.clientID))
	})
})

// --- OUT-STATE --------------------------------------------------------------

// Sparkplug 2.2 p.22 §8.2; 3.0 message-flow-edge-node-birth-publish-phid-wait, message-flow-edge-node-birth-publish-phid-wait-id, message-flow-edge-node-birth-publish-phid-wait-online and 7 more. Same as 2.2 and 3.0.
var _ = Describe("OUT-STATE-01: no primary host setting, births without waiting for STATE", Label(specificationLabel), func() {
	It("declares no configuration field for a primary host or STATE", func() {
		spec, found := service.GlobalEnvironment().GetOutputConfig("sparkplug_b")
		Expect(found).To(BeTrue())
		specJSON, err := spec.FormatJSON()
		Expect(err).NotTo(HaveOccurred())
		var decoded any
		Expect(json.Unmarshal(specJSON, &decoded)).To(Succeed())
		fields := outSessionFieldNames(decoded, "")
		Expect(fields).To(ContainElement("mqtt.urls"))
		Expect(fields).To(ContainElement("identity.edge_node_id"))
		for _, field := range fields {
			lower := strings.ToLower(field)
			Expect(lower).NotTo(ContainSubstring("primary"))
			Expect(lower).NotTo(ContainSubstring("host"))
			Expect(lower).NotTo(ContainSubstring("state"))
		}
		AddReportEntry("configuration fields", strings.Join(fields, ", "))
	})

	It("publishes its births while the broker holds an OFFLINE STATE of a host, and subscribes to nothing but NCMD", func() {
		hostID := uniqueName("host")
		stateWriter := connectTestClient(uniqueName("state"))
		offline := fmt.Sprintf(`{"online":false,"timestamp":%d}`, outSessionMillisecondsNow())
		stateTopics := []string{"spBv1.0/STATE/" + hostID, "STATE/" + hostID}
		stateValues := []string{offline, "OFFLINE"}
		for index, topic := range stateTopics {
			token := stateWriter.Publish(topic, 1, true, stateValues[index])
			Expect(token.WaitTimeout(5*time.Second)).To(BeTrue(), "could not set the test up: no PUBACK for the retained STATE on %s", topic)
			Expect(token.Error()).NotTo(HaveOccurred(), "could not set the test up: the retained STATE on %s", topic)
		}
		DeferCleanup(func() {
			stateWriter.Publish("spBv1.0/STATE/"+hostID, 1, true, []byte{}).WaitTimeout(5 * time.Second)
			stateWriter.Publish("STATE/"+hostID, 1, true, []byte{}).WaitTimeout(5 * time.Second)
		})
		stateReader := newObserver(stateTopics...)
		for _, topic := range stateTopics {
			Eventually(func() []observedMessage { return stateReader.onTopic(topic) }, 5*time.Second, 20*time.Millisecond).
				Should(ContainElement(HaveField("Retained", BeTrue())), "could not set the test up: the broker holds no retained STATE on %s", topic)
		}

		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		Expect(output.send(tagMessage("plant.line1", "temperature"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DBIRTH", "plant:line1"), 1)
		watcher.waitForTopic(settings.deviceTopic("DDATA", "plant:line1"), 1)

		Expect(relay.subscriptions(1)).To(Equal([]outSessionSubscription{{filter: settings.topic("NCMD"), qos: 1}}))
	})
})

// outSessionFieldNames lists the dotted name of every field in a Benthos config spec as FormatJSON prints it.
func outSessionFieldNames(node any, prefix string) []string {
	var names []string
	switch typed := node.(type) {
	case []any:
		for _, element := range typed {
			names = append(names, outSessionFieldNames(element, prefix)...)
		}
	case map[string]any:
		name, isField := typed["name"].(string)
		if !isField || typed["kind"] == nil {
			for _, value := range typed {
				names = append(names, outSessionFieldNames(value, prefix)...)
			}
			return names
		}
		path := strings.TrimPrefix(prefix+"."+name, ".")
		if name != "" {
			names = append(names, path)
		}
		names = append(names, outSessionFieldNames(typed["children"], path)...)
	}
	return names
}

// Sparkplug 2.2 p.30 §10, p.19 §8; 3.0 operational-behavior-primary-application-state-with-multiple-servers-state-subs, operational-behavior-primary-application-state-with-multiple-servers-walk, operational-behavior-edge-node-birth-sequence-wait. Differs from 2.2 and 3.0 (SHOULD in 3.0, non-default setting).
var _ = Describe("OUT-STATE-02: several brokers and the primary host STATE", Label(specificationLabel), func() {
	It("never subscribes to STATE and stays on the first broker while the primary host is OFFLINE there", func() {
		first := newOutSessionRelay(brokerAddress())
		second := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(first.url(), second.url())
		hostID := uniqueName("host")
		watcher := newObserver(settings.topic("NBIRTH"))
		startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		stateWriter := connectTestClient(uniqueName("state"))
		publishTo(stateWriter, "spBv1.0/STATE/"+hostID, []byte(fmt.Sprintf(`{"online":false,"timestamp":%d}`, outSessionMillisecondsNow())))
		publishTo(stateWriter, "STATE/"+hostID, []byte("OFFLINE"))

		Consistently(func() int { return first.connectionCount() + second.connectionCount() }, 3*time.Second, 100*time.Millisecond).
			Should(Equal(1))
		Expect(first.connectionCount()).To(Equal(1))
		Expect(first.packetsOfType(outSessionPacketDisconnect)).To(BeEmpty())
		Expect(first.subscriptions(1)).To(Equal([]outSessionSubscription{{filter: settings.topic("NCMD"), qos: 1}}))
	})
})

// --- OUT-DEATH --------------------------------------------------------------

// Sparkplug 2.2 p.32 §11; 3.0 operational-behavior-edge-node-intentional-disconnect-ndeath, operational-behavior-edge-node-intentional-disconnect-packet, payloads-ndeath-will-message-publisher and 1 more. Same as 2.2 and 3.0.
var _ = Describe("OUT-DEATH-01: the NDEATH on a clean shutdown", Label(specificationLabel), func() {
	It("publishes an NDEATH on the Will topic with the current bdSeq, then sends DISCONNECT", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		ndeathTopic := settings.topic("NDEATH")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		host := connectTestClient(uniqueName("host"))
		publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())
		watcher.waitForTopic(settings.topic("NBIRTH"), 2)

		output.stop()
		connect := relay.waitForConnect(1)
		Expect(connect.willTopic).To(Equal(ndeathTopic))
		Expect(outSessionBdSeq(decodeSparkplug(connect.willPayload))).To(BeZero())
		ndeath := decodeSparkplug(watcher.waitForTopic(ndeathTopic, 1)[0].Payload)
		Expect(outSessionBdSeq(ndeath)).To(Equal(uint64(1)))

		published := relay.waitForPublish(1, ndeathTopic)
		disconnect := relay.waitForPacket("DISCONNECT", func(candidate outSessionPacket) bool {
			return candidate.packet.head.packetType == outSessionPacketDisconnect
		})
		Expect(disconnect.at).To(BeTemporally(">", published.at))
		Expect(disconnect.at.Sub(published.at)).To(BeNumerically("<", time.Second))
	})

	It("waits 5 seconds for an unacknowledged NDEATH and then sends DISCONNECT", func() {
		proxy := newFaultProxy()
		relay := newOutSessionRelay(strings.TrimPrefix(proxy.url(), "tcp://"))
		settings := newOutputSettings(relay.url())
		ndeathTopic := settings.topic("NDEATH")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		held := outSessionHoldPubacks(proxy, ndeathTopic, make(chan struct{}))
		output.stop()
		outSessionExpectHeld(held, "NDEATH")

		watcher.waitForTopic(ndeathTopic, 1)
		published := relay.waitForPublish(1, ndeathTopic)
		disconnect := relay.waitForPacket("DISCONNECT", func(candidate outSessionPacket) bool {
			return candidate.packet.head.packetType == outSessionPacketDisconnect
		})
		AddReportEntry("NDEATH to DISCONNECT", disconnect.at.Sub(published.at).String())
		AddReportEntry("success log lines for the unacknowledged NDEATH", output.logs.count("Published retained DEATH message before disconnect"))
		Expect(disconnect.at.Sub(published.at)).To(BeNumerically("~", 5*time.Second, 500*time.Millisecond))
	})
})

// Sparkplug: not covered.
var _ = Describe("OUT-DEATH-02: QoS and retain flag of the death message on shutdown", Label(specificationLabel), func() {
	for _, configured := range []int{-1, 0, 2} {
		name := fmt.Sprintf("uses mqtt.qos %d and retain true", configured)
		if configured == -1 {
			name = "uses the default QoS 1 and retain true"
		}
		It(name, func() {
			relay := newOutSessionRelay(brokerAddress())
			settings := newOutputSettings(relay.url())
			ndeathTopic := settings.topic("NDEATH")
			yaml := settings.yaml()
			expectedQoS := byte(1)
			if configured == -1 {
				yaml = outSessionYAMLWithout(yaml, "    qos: 1\n")
			} else {
				settings.qos = configured
				yaml = settings.yaml()
				expectedQoS = byte(configured)
			}
			watcher := newObserver(settings.topic("NBIRTH"))
			output := startOutput(yaml)
			watcher.waitForTopic(settings.topic("NBIRTH"), 1)
			output.stop()

			published := relay.waitForPublish(1, ndeathTopic)
			Expect(outSessionPublishQoS(published.packet)).To(Equal(expectedQoS))
			Expect(outSessionPublishRetained(published.packet)).To(BeTrue())
			retained := newObserver(ndeathTopic).waitForTopic(ndeathTopic, 1)[0]
			Expect(retained.Retained).To(BeTrue())
		})
	}
})

// Sparkplug 2.2 p.60 §16.8, p.46 §15.1.1, p.67 §17.7; 3.0 topics-ndeath-payload, topics-ndeath-seq, payloads-ndeath-seq. Differs from 3.0 only.
var _ = Describe("OUT-DEATH-03: the NDEATH payload holds seq 0 and only bdSeq", Label(specificationLabel), func() {
	It("publishes seq 0 and the single metric bdSeq in the Will and in the NDEATH after DATA messages", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		for value := range 3 {
			Expect(output.send(tagMessage("plant.line1", "temperature"), fmt.Sprintf(`{"value": %d}`, value))).To(Succeed())
		}
		lastData := decodeSparkplug(watcher.waitForTopic(settings.deviceTopic("DDATA", "plant:line1"), 3)[2].Payload)
		Expect(lastData.GetSeq()).To(Equal(uint64(4)))

		// read the plugin's NDEATH, because the broker's Will for a missing NDEATH has the same seq and metric
		output.stop()
		shutdownDeath := relay.waitForPublish(1, settings.topic("NDEATH")).packet.payload
		for _, raw := range [][]byte{relay.waitForConnect(1).willPayload, shutdownDeath} {
			death := decodeSparkplug(raw)
			Expect(death.Seq).NotTo(BeNil())
			Expect(death.GetSeq()).To(BeZero())
			Expect(metricNames(death)).To(Equal([]string{"bdSeq"}))
			Expect(death.Timestamp).NotTo(BeNil())
		}
	})
})

// Sparkplug 2.2 p.16 §7.3.2, p.25 §8.3, p.60 §16.7, p.67 §17.8; 3.0 operational-behavior-device-ddeath, topics-ddeath-topic, topics-ddeath-mqtt and 5 more. Differs from 2.2 and 3.0.
var _ = Describe("OUT-DEATH-04: DDEATH messages", Label(specificationLabel), func() {
	It("never publishes a DDEATH without identity.device_id, also not for the Will or on shutdown", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		ndeathTopic := settings.topic("NDEATH")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		Expect(output.send(tagMessage("plant.line1", "temperature"), `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line2", "pressure"), `{"value": 2}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "plant:line2"), 1)
		host := connectTestClient(uniqueName("host"))
		publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())
		watcher.waitForTopic(settings.deviceTopic("DBIRTH", "plant:line2"), 2)

		relay.dropConnections()
		watcher.waitForTopic(ndeathTopic, 1)
		watcher.waitForTopic(settings.topic("NBIRTH"), 3)
		output.stop()
		watcher.waitForTopic(ndeathTopic, 2)
		relay.waitForDisconnect()

		Expect(relay.waitForConnect(1).willTopic).To(Equal(ndeathTopic))
		Expect(relay.waitForConnect(2).willTopic).To(Equal(ndeathTopic))
		Expect(relay.publishTopics()).To(ContainElement(ndeathTopic))
		Expect(relay.publishTopics()).NotTo(ContainElement(ContainSubstring("/DDEATH/")))
		Expect(watcher.topics()).NotTo(ContainElement(ContainSubstring("/DDEATH/")))
	})

	It("with identity.device_id, publishes the DDEATH of that device on shutdown with the NDEATH payload", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		settings.deviceID = "static"
		ddeathTopic := settings.deviceTopic("DDEATH", "static")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.deviceTopic("DBIRTH", "static"), 1)

		Expect(relay.waitForConnect(1).willTopic).To(Equal(ddeathTopic))
		output.stop()
		relay.waitForDisconnect()
		// read the plugin's DDEATH, because the broker's Will for a missing DDEATH has the same seq and metric
		ddeath := decodeSparkplug(relay.waitForPublish(1, ddeathTopic).packet.payload)
		Expect(ddeath.Seq).NotTo(BeNil())
		Expect(ddeath.GetSeq()).To(BeZero())
		Expect(metricNames(ddeath)).To(Equal([]string{"bdSeq"}))
		Expect(outSessionBdSeq(ddeath)).To(BeZero())
		watcher.waitForTopic(ddeathTopic, 1)
		Expect(relay.publishTopics()).NotTo(ContainElement(settings.topic("NDEATH")))
		Expect(watcher.onTopic(settings.topic("NDEATH"))).To(BeEmpty())
	})
})

// Sparkplug 2.2 p.60 §16.8, p.67 §17.7; 3.0 no tck-id. Same as 2.2 and 3.0.
var _ = Describe("OUT-DEATH-05: the NDEATH payload timestamp", Label(specificationLabel), func() {
	It("holds the time of Connect in the Will and the shutdown time in the NDEATH published on shutdown", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		ndeathTopic := settings.topic("NDEATH")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		beforeConnect := outSessionMillisecondsNow()
		output := startOutput(settings.yaml())
		connect := relay.waitForConnect(1)
		afterConnect := outSessionMillisecondsNow()
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		willTimestamp := decodeSparkplug(connect.willPayload).GetTimestamp()
		Expect(willTimestamp).To(BeNumerically(">=", beforeConnect))
		Expect(willTimestamp).To(BeNumerically("<=", afterConnect))

		// the Will that the broker publishes 2 seconds later still holds the Connect time
		time.Sleep(2 * time.Second)
		relay.dropConnections()
		publishedWill := decodeSparkplug(watcher.waitForTopic(ndeathTopic, 1)[0].Payload)
		Expect(publishedWill.GetTimestamp()).To(Equal(willTimestamp))
		watcher.waitForTopic(settings.topic("NBIRTH"), 2)

		beforeShutdown := outSessionMillisecondsNow()
		output.stop()
		afterShutdown := outSessionMillisecondsNow()
		shutdownDeath := decodeSparkplug(watcher.waitForTopic(ndeathTopic, 2)[1].Payload)
		Expect(shutdownDeath.GetTimestamp()).To(BeNumerically(">=", beforeShutdown))
		Expect(shutdownDeath.GetTimestamp()).To(BeNumerically("<=", afterShutdown))
		AddReportEntry("Will timestamp, shutdown NDEATH timestamp", fmt.Sprintf("%d, %d", willTimestamp, shutdownDeath.GetTimestamp()))
	})
})

// Sparkplug 2.2 p.32 §11; 3.0 operational-behavior-edge-node-intentional-disconnect-ndeath, payloads-ndeath-will-message-publisher-disconnect-mqtt311. Differs from 3.0 only (non-default setting).
var _ = Describe("OUT-DEATH-06: the DDEATH on a clean shutdown with identity.device_id", Label(specificationLabel), func() {
	It("publishes a DDEATH on the Will topic with the current bdSeq and the shutdown time, no NDEATH, then DISCONNECT", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		settings.deviceID = "static"
		dbirthTopic := settings.deviceTopic("DBIRTH", "static")
		ddeathTopic := settings.deviceTopic("DDEATH", "static")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(dbirthTopic, 1)
		host := connectTestClient(uniqueName("host"))
		publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())
		Expect(outSessionBdSeq(decodeSparkplug(watcher.waitForTopic(dbirthTopic, 2)[1].Payload))).To(Equal(uint64(1)))

		beforeShutdown := outSessionMillisecondsNow()
		output.stop()
		connect := relay.waitForConnect(1)
		Expect(connect.willTopic).To(Equal(ddeathTopic))
		Expect(outSessionBdSeq(decodeSparkplug(connect.willPayload))).To(BeZero())
		ddeath := decodeSparkplug(watcher.waitForTopic(ddeathTopic, 1)[0].Payload)
		Expect(outSessionBdSeq(ddeath)).To(Equal(uint64(1)))
		Expect(ddeath.Seq).NotTo(BeNil())
		Expect(ddeath.GetSeq()).To(BeZero())
		Expect(ddeath.GetTimestamp()).To(BeNumerically(">=", beforeShutdown))

		published := relay.waitForPublish(1, ddeathTopic)
		disconnect := relay.waitForDisconnect()
		Expect(disconnect.at).To(BeTemporally(">", published.at))
		Expect(relay.publishTopics()).NotTo(ContainElement(settings.topic("NDEATH")))
		Expect(watcher.onTopic(settings.topic("NDEATH"))).To(BeEmpty())
	})
})

// --- OUT-CMD ----------------------------------------------------------------

// Sparkplug 2.2 p.23 §8.2; 3.0 message-flow-edge-node-ncmd-subscribe. Same as 2.2 and 3.0.
var _ = Describe("OUT-CMD-01: the NCMD subscription after every connect", Label(specificationLabel), func() {
	It("subscribes to the NCMD topic with QoS 1 on the first connection and after each reconnect", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		settings.qos = 0
		nbirthTopic := settings.topic("NBIRTH")
		watcher := newObserver(nbirthTopic)
		startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)

		expected := []outSessionSubscription{{filter: settings.topic("NCMD"), qos: 1}}
		Eventually(func() []outSessionSubscription { return relay.subscriptions(1) }, 10*time.Second).Should(Equal(expected))
		for connection := 2; connection <= 3; connection++ {
			relay.dropConnections()
			watcher.waitForTopic(nbirthTopic, connection)
			Eventually(func() []outSessionSubscription { return relay.subscriptions(connection) }, 10*time.Second).Should(Equal(expected))
		}
	})
})

// Sparkplug 2.2 p.23 §8.2; 3.0 no tck-id. Differs from 3.0 only.
var _ = Describe("OUT-CMD-02: the NCMD subscription follows the NBIRTH", Label(specificationLabel), func() {
	It("writes no SUBSCRIBE until the NBIRTH publish is acknowledged", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		nbirthTopic := settings.topic("NBIRTH")
		releaseBirth := make(chan struct{})
		held := outSessionHoldPubacks(proxy, nbirthTopic, releaseBirth)
		watcher := newObserver(nbirthTopic)
		startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		outSessionExpectHeld(held, "NBIRTH")

		Consistently(func() []byte { return proxy.pluginPacketTypes(1) }, 2*time.Second, 50*time.Millisecond).
			ShouldNot(ContainElement(mqttPacketSubscribe))
		close(releaseBirth)
		Eventually(func() []byte { return proxy.pluginPacketTypes(1) }, 10*time.Second).Should(ContainElement(mqttPacketSubscribe))

		types := proxy.pluginPacketTypes(1)
		Expect(types[:3]).To(Equal([]byte{mqttPacketConnect, mqttPacketPublish, mqttPacketSubscribe}))
		Expect(proxy.pluginPublishes(1)[0].topic).To(Equal(nbirthTopic))
	})
})

// Sparkplug 2.2 p.23 §8.2; 3.0 message-flow-device-dcmd-subscribe. Same as 2.2 and 3.0.
var _ = Describe("OUT-CMD-03: no DCMD subscription, and NCMD metrics other than the rebirth request are ignored", Label(specificationLabel), func() {
	It("subscribes to no DCMD topic, also with identity.device_id", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		settings.deviceID = "static"
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.deviceTopic("DBIRTH", "static"), 1)

		// Write waits for the NBIRTH mutex, which onConnect holds until its SUBACK, so after this DDATA every subscription is recorded
		Expect(output.send(tagMessage("plant.line1", "temperature"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "static"), 1)
		Expect(relay.subscriptions(1)).To(Equal([]outSessionSubscription{{filter: settings.topic("NCMD"), qos: 1}}))
	})

	It("ignores DCMD messages and NCMD metrics other than Node Control/Rebirth true, so a host cannot write a value", func() {
		relay := newOutSessionRelay(brokerAddress())
		settings := newOutputSettings(relay.url())
		settings.topLevel = `  metrics:
    - name: setpoint
      alias: 10
      type: string
      value_from: value
`
		nbirthTopic := settings.topic("NBIRTH")
		watcher := newObserver("spBv1.0/" + settings.groupID + "/#")
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		Expect(output.send(tagMessage("plant.line1", "temperature"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "plant:line1"), 1)
		host := connectTestClient(uniqueName("host"))
		messagesBefore := len(outSessionOutputMessages(watcher))

		publishTo(host, settings.topic("NCMD"), sparkplugPayload(0, outSessionStringMetric("setpoint", "written by host")))
		publishTo(host, settings.topic("NCMD"), sparkplugPayload(0, outSessionBooleanMetric("Node Control/Reboot", 0, false, true)))
		publishTo(host, settings.topic("NCMD"), sparkplugPayload(0, outSessionBooleanMetric("Node Control/Rebirth", 0, false, false)))
		publishTo(host, settings.deviceTopic("DCMD", "plant:line1"), sparkplugPayload(0, outSessionStringMetric("temperature", "99")))
		publishTo(host, settings.deviceTopic("DCMD", "plant:line1"), rebirthRequestPayload())

		Eventually(func() int { return output.logs.count("No valid rebirth request found") }, 10*time.Second).Should(Equal(3))
		Consistently(func() int { return len(outSessionOutputMessages(watcher)) }, 2*time.Second, 100*time.Millisecond).
			Should(Equal(messagesBefore))
		Expect(output.logs.count("Received rebirth command on topic")).To(Equal(3))

		publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())
		rebirth := decodeSparkplug(watcher.waitForTopic(nbirthTopic, 2)[1].Payload)
		Expect(metricNamed(rebirth, "setpoint").GetIsNull()).To(BeTrue())
		Expect(metricNamed(rebirth, "setpoint").GetStringValue()).To(BeEmpty())
	})
})

// outSessionOutputMessages leaves out the commands the test host published.
func outSessionOutputMessages(watcher *observer) []observedMessage {
	var published []observedMessage
	for _, message := range watcher.all() {
		if strings.Contains(message.Topic, "/NCMD/") || strings.Contains(message.Topic, "/DCMD/") {
			continue
		}
		published = append(published, message)
	}
	return published
}

// Sparkplug: not covered.
var _ = Describe("OUT-CMD-06: a rebirth request by alias 1 without a name", Label(specificationLabel), func() {
	It("handles a metric with alias 1, no name and Boolean true as a rebirth request, and no other alias or value", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		nbirthTopic := settings.topic("NBIRTH")
		watcher := newObserver(nbirthTopic)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		host := connectTestClient(uniqueName("host"))

		publishTo(host, settings.topic("NCMD"), sparkplugPayload(0, outSessionBooleanMetric("", 1, true, false)))
		publishTo(host, settings.topic("NCMD"), sparkplugPayload(0, outSessionBooleanMetric("", 2, true, true)))
		publishTo(host, settings.topic("NCMD"), sparkplugPayload(0, outSessionBooleanMetric("Other", 1, true, true)))
		Eventually(func() int { return output.logs.count("No valid rebirth request found") }, 10*time.Second).Should(Equal(3))

		publishTo(host, settings.topic("NCMD"), sparkplugPayload(0, outSessionBooleanMetric("", 1, true, true)))
		rebirth := decodeSparkplug(watcher.waitForTopic(nbirthTopic, 2)[1].Payload)
		Expect(outSessionBdSeq(rebirth)).To(Equal(uint64(1)))
		Consistently(func() int { return len(watcher.onTopic(nbirthTopic)) }, time.Second, 100*time.Millisecond).Should(Equal(2))
	})
})
