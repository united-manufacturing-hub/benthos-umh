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

// Tests of the sparkplug_b input against IN-SESS, IN-STATE and IN-CMD, with a relay that parses every packet the plugin writes.

package sparkplug_plugin_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	sparkplugb "github.com/united-manufacturing-hub/benthos-umh/sparkplug_plugin/sparkplugb"
)

const inSessionPacketDisconnect byte = 14

var inSessionRoles = []string{"secondary_passive", "secondary_active", "primary"}

// --- Recording relay -------------------------------------------------------

type inSessionWirePacket struct {
	connection int
	at         time.Time
	packet     mqttPacket
}

type inSessionWire struct {
	listener net.Listener
	upstream string

	mu          sync.Mutex
	refusing    bool
	connections []net.Conn
	accepted    int
	packets     []inSessionWirePacket
}

// inSessionNewWire relays between the plugin and upstream (host:port) and records every packet the plugin writes.
func inSessionNewWire(upstream string) *inSessionWire {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	wire := &inSessionWire{listener: listener, upstream: upstream}
	go wire.accept()
	DeferCleanup(wire.shutdown)
	DeferCleanup(func() {
		if CurrentSpecReport().Failed() {
			GinkgoWriter.Printf("relay packets:\n%s\n", wire.describe())
		}
	})
	return wire
}

func inSessionWireToBroker() *inSessionWire {
	return inSessionNewWire(brokerAddress())
}

func inSessionWireToProxy(proxy *faultProxy) *inSessionWire {
	return inSessionNewWire(strings.TrimPrefix(proxy.url(), "tcp://"))
}

func (w *inSessionWire) url() string {
	return "tcp://" + w.listener.Addr().String()
}

func inSessionReset(connection net.Conn) {
	if tcp, ok := connection.(*net.TCPConn); ok {
		_ = tcp.SetLinger(0)
	}
	_ = connection.Close()
}

func (w *inSessionWire) accept() {
	for {
		plugin, err := w.listener.Accept()
		if err != nil {
			return
		}
		if w.isRefusing() {
			inSessionReset(plugin)
			continue
		}
		upstream, err := net.Dial("tcp", w.upstream)
		if err != nil {
			inSessionReset(plugin)
			continue
		}
		index, added := w.addConnection(plugin, upstream)
		if !added {
			inSessionReset(plugin)
			_ = upstream.Close()
			continue
		}
		go w.forwardFromPlugin(index, plugin, upstream)
		go inSessionForwardToPlugin(plugin, upstream)
	}
}

func (w *inSessionWire) isRefusing() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.refusing
}

// addConnection checks refusing under the lock that appends, so shutdown cannot miss a connection accepted while it runs.
func (w *inSessionWire) addConnection(plugin net.Conn, upstream net.Conn) (int, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.refusing {
		return 0, false
	}
	w.connections = append(w.connections, plugin, upstream)
	w.accepted++
	return w.accepted, true
}

// forwardFromPlugin closes upstream with FIN, because a reset right after the DISCONNECT can make Mosquitto publish the Will.
func (w *inSessionWire) forwardFromPlugin(index int, plugin net.Conn, upstream net.Conn) {
	defer upstream.Close()
	defer inSessionReset(plugin)
	for {
		head, consumed, err := readPacketHead(plugin)
		if err != nil {
			return
		}
		packet, err := readPacketRest(plugin, head, consumed)
		if err != nil {
			return
		}
		w.record(index, packet)
		if _, err := upstream.Write(packet.raw); err != nil {
			return
		}
	}
}

// inSessionForwardToPlugin leaves upstream to forwardFromPlugin, which may still have to forward the DISCONNECT.
func inSessionForwardToPlugin(plugin net.Conn, upstream net.Conn) {
	defer inSessionReset(plugin)
	buffer := make([]byte, 32*1024)
	for {
		read, err := upstream.Read(buffer)
		if read > 0 {
			_, _ = plugin.Write(buffer[:read])
		}
		if err != nil {
			return
		}
	}
}

func (w *inSessionWire) record(index int, packet mqttPacket) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.packets = append(w.packets, inSessionWirePacket{connection: index, at: time.Now(), packet: packet})
}

func (w *inSessionWire) refuseConnections(refuse bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.refusing = refuse
}

// dropConnections resets both sides, so the broker sees no DISCONNECT and publishes the Will.
func (w *inSessionWire) dropConnections() {
	w.mu.Lock()
	connections := append([]net.Conn(nil), w.connections...)
	w.mu.Unlock()
	for _, connection := range connections {
		inSessionReset(connection)
	}
}

func (w *inSessionWire) shutdown() {
	w.refuseConnections(true)
	_ = w.listener.Close()
	w.dropConnections()
}

func (w *inSessionWire) all() []inSessionWirePacket {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]inSessionWirePacket(nil), w.packets...)
}

func (w *inSessionWire) ofType(packetType byte) []inSessionWirePacket {
	var matching []inSessionWirePacket
	for _, recorded := range w.all() {
		if recorded.packet.head.packetType == packetType {
			matching = append(matching, recorded)
		}
	}
	return matching
}

func (w *inSessionWire) connects() []inSessionConnect {
	var connects []inSessionConnect
	for _, recorded := range w.ofType(mqttPacketConnect) {
		connects = append(connects, inSessionParseConnect(recorded.packet))
	}
	return connects
}

func (w *inSessionWire) publishesOn(topic string) []inSessionWirePacket {
	var matching []inSessionWirePacket
	for _, recorded := range w.ofType(mqttPacketPublish) {
		if recorded.packet.head.topic == topic {
			matching = append(matching, recorded)
		}
	}
	return matching
}

func (w *inSessionWire) subscribeFilters(connection int) []string {
	var filters []string
	for _, recorded := range w.ofType(mqttPacketSubscribe) {
		if recorded.connection == connection {
			filters = append(filters, inSessionParseSubscribeFilters(recorded.packet)...)
		}
	}
	return filters
}

func (w *inSessionWire) waitForConnects(count int) []inSessionConnect {
	Eventually(func() int { return len(w.connects()) }, 30*time.Second, 20*time.Millisecond).
		Should(BeNumerically(">=", count), "CONNECT packets")
	return w.connects()
}

func (w *inSessionWire) waitForPublishes(topic string, count int) []inSessionWirePacket {
	Eventually(func() int { return len(w.publishesOn(topic)) }, 30*time.Second, 20*time.Millisecond).
		Should(BeNumerically(">=", count), "PUBLISH packets on %s", topic)
	return w.publishesOn(topic)
}

// waitForDisconnect waits for exactly one DISCONNECT, which the relay can read after the stream has stopped.
func (w *inSessionWire) waitForDisconnect() []inSessionWirePacket {
	Eventually(func() int { return len(w.ofType(inSessionPacketDisconnect)) }, 5*time.Second, 10*time.Millisecond).
		Should(BeNumerically(">=", 1), "DISCONNECT packets")
	disconnects := w.ofType(inSessionPacketDisconnect)
	Expect(disconnects).To(HaveLen(1))
	return disconnects
}

func (w *inSessionWire) describe() string {
	var lines []string
	for _, recorded := range w.all() {
		lines = append(lines, fmt.Sprintf("conn=%d at=%s type=%d flags=%04b topic=%q",
			recorded.connection, recorded.at.Format("15:04:05.000"), recorded.packet.head.packetType,
			recorded.packet.head.flags, recorded.packet.head.topic))
	}
	return strings.Join(lines, "\n")
}

// --- Packet fields ---------------------------------------------------------

type inSessionConnect struct {
	clientID     string
	cleanSession bool
	willFlag     bool
	willQoS      byte
	willRetain   bool
	willTopic    string
	willPayload  string
}

func inSessionBody(packet mqttPacket) []byte {
	return packet.raw[len(packet.raw)-packet.head.remainingLength:]
}

func inSessionReadString(body []byte, offset int) (string, int) {
	length := int(binary.BigEndian.Uint16(body[offset : offset+2]))
	end := offset + 2 + length
	return string(body[offset+2 : end]), end
}

// inSessionParseConnect reads the MQTT 3.1.1 CONNECT variable header and payload (§3.1.2, §3.1.3).
func inSessionParseConnect(packet mqttPacket) inSessionConnect {
	body := inSessionBody(packet)
	_, offset := inSessionReadString(body, 0)
	offset++ // protocol level
	flags := body[offset]
	offset += 3 // connect flags, keep alive
	connect := inSessionConnect{
		cleanSession: flags&0x02 != 0,
		willFlag:     flags&0x04 != 0,
		willQoS:      (flags >> 3) & 0x03,
		willRetain:   flags&0x20 != 0,
	}
	connect.clientID, offset = inSessionReadString(body, offset)
	if !connect.willFlag {
		return connect
	}
	connect.willTopic, offset = inSessionReadString(body, offset)
	connect.willPayload, _ = inSessionReadString(body, offset)
	return connect
}

func inSessionParseSubscribeFilters(packet mqttPacket) []string {
	body := inSessionBody(packet)
	var filters []string
	offset := 2 // packet identifier
	for offset < len(body) {
		var filter string
		filter, offset = inSessionReadString(body, offset)
		offset++ // requested QoS
		filters = append(filters, filter)
	}
	return filters
}

func inSessionQoS(packet mqttPacket) byte {
	return (packet.head.flags >> 1) & 0x03
}

func inSessionRetained(packet mqttPacket) bool {
	return packet.head.flags&0x01 != 0
}

// --- Subscriber that keeps QoS and retain ----------------------------------

type inSessionReceived struct {
	topic    string
	payload  string
	qos      byte
	retained bool
}

type inSessionSubscriber struct {
	mu       sync.Mutex
	received []inSessionReceived
}

// inSessionSubscribe subscribes with QoS 2, so a message arrives with the QoS it was published with.
func inSessionSubscribe(filter string) *inSessionSubscriber {
	subscriber := &inSessionSubscriber{}
	client := connectTestClient(uniqueName("subscriber"))
	token := client.Subscribe(filter, 2, subscriber.record)
	Expect(token.WaitTimeout(5 * time.Second)).To(BeTrue())
	Expect(token.Error()).NotTo(HaveOccurred())
	return subscriber
}

func (s *inSessionSubscriber) record(_ mqtt.Client, message mqtt.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.received = append(s.received, inSessionReceived{
		topic:    message.Topic(),
		payload:  string(message.Payload()),
		qos:      message.Qos(),
		retained: message.Retained(),
	})
}

func (s *inSessionSubscriber) all() []inSessionReceived {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]inSessionReceived(nil), s.received...)
}

// live leaves out the retained messages that earlier tests left behind.
func (s *inSessionSubscriber) live() []inSessionReceived {
	var live []inSessionReceived
	for _, message := range s.all() {
		if !message.retained {
			live = append(live, message)
		}
	}
	return live
}

func (s *inSessionSubscriber) livePayloads() []string {
	var payloads []string
	for _, message := range s.live() {
		payloads = append(payloads, message.payload)
	}
	return payloads
}

func (s *inSessionSubscriber) liveCount() int {
	return len(s.live())
}

func (s *inSessionSubscriber) count() int {
	return len(s.all())
}

func (s *inSessionSubscriber) waitFor(count int) []inSessionReceived {
	Eventually(s.liveCount, 30*time.Second, 20*time.Millisecond).Should(BeNumerically(">=", count), "messages on the subscriber")
	return s.live()
}

// waitForRetained waits for messages published before the subscription, which arrive retained.
func (s *inSessionSubscriber) waitForRetained(count int) []inSessionReceived {
	Eventually(s.count, 30*time.Second, 20*time.Millisecond).Should(BeNumerically(">=", count), "retained messages on the subscriber")
	return s.all()
}

// inSessionClearRetained disconnects its own client, because it runs as a cleanup, where DeferCleanup is not allowed.
func inSessionClearRetained(topics ...string) {
	options := mqtt.NewClientOptions().
		AddBroker("tcp://" + brokerAddress()).
		SetClientID(uniqueName("cleaner")).
		SetAutoReconnect(false)
	client := mqtt.NewClient(options)
	connected := client.Connect()
	Expect(connected.WaitTimeout(5 * time.Second)).To(BeTrue())
	Expect(connected.Error()).NotTo(HaveOccurred())
	defer client.Disconnect(100)
	for _, topic := range topics {
		token := client.Publish(topic, 1, true, []byte{})
		Expect(token.WaitTimeout(5 * time.Second)).To(BeTrue())
		Expect(token.Error()).NotTo(HaveOccurred())
	}
}

// --- Settings and triggers -------------------------------------------------

func inSessionYAMLWithout(settings inputSettings, line string) string {
	inputYAML := settings.yaml()
	Expect(inputYAML).To(ContainSubstring(line))
	return strings.Replace(inputYAML, line, "", 1)
}

func inSessionClientIDLine(settings inputSettings) string {
	return fmt.Sprintf("    client_id: %q\n", settings.clientID)
}

func inSessionQoSLine(settings inputSettings) string {
	return fmt.Sprintf("    qos: %d\n", settings.qos)
}

// inSessionStartError runs a stream with the input and returns the error that stops it.
func inSessionStartError(inputYAML string) error {
	builder := service.NewStreamBuilder()
	Expect(builder.AddInputYAML(inputYAML)).To(Succeed())
	Expect(builder.AddConsumerFunc(func(context.Context, *service.Message) error { return nil })).To(Succeed())
	stream, err := builder.Build()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return stream.Run(ctx)
}

func inSessionWaitForSubscribed(input *inputUnderTest, settings inputSettings) {
	input.waitForLog(settings.subscribedLog(settings.groupID))
}

func inSessionPublishDiscoveryTrigger(settings inputSettings, node string) {
	edge := connectTestClient(uniqueName("edge"))
	publishTo(edge, settings.nodeTopic("NDATA", node), sparkplugPayload(1, longMetric("temperature", 7, 20)))
}

func inSessionDoubleMetric(name string, value float64) *sparkplugb.Payload_Metric {
	datatype := uint32(10) // Double
	return &sparkplugb.Payload_Metric{
		Name:     &name,
		Datatype: &datatype,
		Value:    &sparkplugb.Payload_Metric_DoubleValue{DoubleValue: value},
	}
}

func inSessionStringMetric(name string, value string) *sparkplugb.Payload_Metric {
	datatype := uint32(12) // String
	return &sparkplugb.Payload_Metric{
		Name:     &name,
		Datatype: &datatype,
		Value:    &sparkplugb.Payload_Metric_StringValue{StringValue: value},
	}
}

// inSessionSettledCounter waits until the counter keeps one value for 500 ms, because the input increments messages_dropped after messages_received.
func inSessionSettledCounter(input *inputUnderTest, name string) float64 {
	var settled float64
	Eventually(func(g Gomega) {
		before := input.counter(name)
		time.Sleep(500 * time.Millisecond)
		g.Expect(input.counter(name)).To(Equal(before), "%s changed within 500 ms", name)
		settled = before
	}, 30*time.Second).Should(Succeed())
	return settled
}

func inSessionSendsRebirths(role string) bool {
	return role != "secondary_passive"
}

// --- Session ---------------------------------------------------------------

// Sparkplug: not covered.
var _ = Describe("IN-SESS-05: the input buffers up to 1000 received messages", Label(specificationLabel), func() {
	It("drops the messages that arrive while the buffer is full and counts them in messages_dropped", func() {
		const burst = 1200
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := startInput(settings.yaml())
		inSessionWaitForSubscribed(input, settings)

		edge := connectTestClient(uniqueName("edge"))
		input.blockConsumer()
		publishTo(edge, settings.nodeTopic("NBIRTH", "first"), sparkplugPayload(0, longMetric("temperature", 1, 1)))
		input.waitForMessageWith("spb_edge_node_id", "first")

		for index := range burst {
			publishTo(edge, settings.nodeTopic("NBIRTH", "burst"), sparkplugPayload(0, longMetric("temperature", 1, uint64(index))))
		}
		Eventually(func() float64 { return input.counter("messages_received") }, 30*time.Second).Should(Equal(float64(burst + 1)))
		dropped := inSessionSettledCounter(input, "messages_dropped")
		// the consumer holds "first"; the pipeline holds at most three more outside the buffer
		Expect(dropped).To(BeNumerically(">=", burst-1003))
		Expect(dropped).To(BeNumerically("<=", burst-1000))
		Expect(input.logs.count("Message buffer full, dropping message")).To(Equal(int(dropped)))

		input.releaseConsumer()
		emitted := burst - int(dropped)
		Eventually(func() int { return len(input.messagesWith("spb_edge_node_id", "burst")) }, 30*time.Second).Should(Equal(emitted))
		Consistently(func() int { return len(input.messagesWith("spb_edge_node_id", "burst")) }, time.Second).Should(Equal(emitted))
		AddReportEntry("messages_dropped", dropped)
	})
})

// Sparkplug 2.2 p.9 §3.7.1; 3.0 no tck-id. Differs from 2.2 and 3.0.
var _ = Describe("IN-SESS-06: the client ID is mqtt.client_id, default benthos-sparkplug-input, and is not made unique", Label(specificationLabel), func() {
	for _, role := range inSessionRoles {
		It("connects with the client ID benthos-sparkplug-input when mqtt.client_id is not set, role "+role, func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings(role, wire.url())
			input := startInput(inSessionYAMLWithout(settings, inSessionClientIDLine(settings)))
			inSessionWaitForSubscribed(input, settings)
			Expect(wire.connects()[0].clientID).To(Equal("benthos-sparkplug-input"))
		})
	}

	It("connects two inputs with the same configured client ID unchanged, and the broker disconnects one when the other connects", func() {
		wire := inSessionWireToBroker()
		settings := newInputSettings("secondary_passive", wire.url())
		baseline := brokerTakeovers(settings.clientID)
		startInput(settings.yaml())
		inSessionWaitForSubscribed(startInput(settings.yaml()), settings)

		Eventually(func() int { return brokerTakeovers(settings.clientID) }, 30*time.Second, 200*time.Millisecond).
			Should(BeNumerically(">", baseline))
		connects := wire.waitForConnects(2)
		for _, connect := range connects {
			Expect(connect.clientID).To(Equal(settings.clientID))
		}
	})
})

// --- Host state (STATE) ----------------------------------------------------

// Sparkplug 2.2 p.17 §7.5; 3.0 host-topic-phid-birth-topic, host-topic-phid-death-topic, operational-behavior-host-application-connect-will-topic and 3 more. Differs from 2.2 only (non-default setting).
var _ = Describe("IN-STATE-01: the primary host publishes STATE on spBv1.0/STATE/<identity.edge_node_id>", Label(specificationLabel), func() {
	It("publishes its STATE birth on spBv1.0/STATE/<edge_node_id> and on no other STATE topic", func() {
		wire := inSessionWireToBroker()
		settings := newInputSettings("primary", wire.url())
		subscriber := inSessionSubscribe("spBv1.0/STATE/#")
		startInput(settings.yaml())

		received := subscriber.waitFor(1)
		Expect(received[0].topic).To(Equal("spBv1.0/STATE/" + settings.edgeNodeID))
		Expect(wire.connects()[0].willTopic).To(Equal("spBv1.0/STATE/" + settings.edgeNodeID))
		Consistently(subscriber.liveCount, time.Second).Should(Equal(1))
	})
})

// Sparkplug 2.2 p.17 §7.5.1, p.60 §16.9; 3.0 host-topic-phid-death-payload, host-topic-phid-death-payload-timestamp-connect, operational-behavior-host-application-connect-will-payload and 2 more. Differs from 3.0 only.
var _ = Describe("IN-STATE-02: the STATE Will payload is the text OFFLINE", Label(specificationLabel), func() {
	for _, role := range inSessionRoles {
		It("registers the Will payload OFFLINE, which the broker publishes when the connection drops, role "+role, func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings(role, wire.url())
			// subscribed before the start, so the primary's ONLINE is always received before the Will
			subscriber := inSessionSubscribe(settings.stateTopic())
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)
			expected := []string{"OFFLINE"}
			if role == "primary" {
				expected = []string{"ONLINE", "OFFLINE"}
				Eventually(subscriber.livePayloads, 30*time.Second, 20*time.Millisecond).Should(Equal([]string{"ONLINE"}))
			}
			Expect(wire.connects()[0].willPayload).To(Equal("OFFLINE"))

			wire.refuseConnections(true)
			wire.dropConnections()
			Eventually(subscriber.livePayloads, 30*time.Second, 20*time.Millisecond).Should(Equal(expected))
		})
	}
})

// Sparkplug 2.2 p.17 §7.5.1, p.20 §8.1; 3.0 host-topic-phid-death-required, host-topic-phid-death-qos, host-topic-phid-death-retain and 5 more. Differs from 2.2 and 3.0 (non-default setting).
var _ = Describe("IN-STATE-03: the STATE Will has retain true and QoS mqtt.qos on every connect", Label(specificationLabel), func() {
	for _, qos := range []int{0, 1, 2} {
		It(fmt.Sprintf("registers the Will with retain true and QoS %d on the first and the second connect", qos), func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings("primary", wire.url())
			settings.qos = qos
			subscriber := inSessionSubscribe(settings.stateTopic())
			input := startInput(settings.yaml())
			subscriber.waitFor(1) // ONLINE

			wire.dropConnections()
			Eventually(func() int { return input.logs.count(settings.subscribedLog(settings.groupID)) }, 30*time.Second).Should(Equal(2))
			wire.refuseConnections(true)
			wire.dropConnections()

			connects := wire.connects()
			Expect(connects).To(HaveLen(2))
			for _, connect := range connects {
				Expect(connect.willFlag).To(BeTrue())
				Expect(connect.willRetain).To(BeTrue())
				Expect(connect.willQoS).To(Equal(byte(qos)))
			}

			Eventually(func() int {
				return len(inSessionPayloads(subscriber.live(), "OFFLINE"))
			}, 30*time.Second).Should(Equal(2))
			for _, will := range inSessionPayloads(subscriber.live(), "OFFLINE") {
				Expect(will.qos).To(Equal(byte(qos)))
			}
			late := inSessionSubscribe(settings.stateTopic())
			retained := late.waitForRetained(1)[0]
			Expect(retained.payload).To(Equal("OFFLINE"))
			Expect(retained.retained).To(BeTrue())
		})
	}

	It("registers the Will with QoS 1 when mqtt.qos is not set", func() {
		wire := inSessionWireToBroker()
		settings := newInputSettings("secondary_passive", wire.url())
		input := startInput(inSessionYAMLWithout(settings, inSessionQoSLine(settings)))
		inSessionWaitForSubscribed(input, settings)
		Expect(wire.connects()[0].willQoS).To(Equal(byte(1)))
		Expect(wire.connects()[0].willRetain).To(BeTrue())
	})
})

func inSessionPayloads(received []inSessionReceived, payload string) []inSessionReceived {
	var matching []inSessionReceived
	for _, message := range received {
		if message.payload == payload {
			matching = append(matching, message)
		}
	}
	return matching
}

// Sparkplug 2.2 p.26 §8.4; 3.0 intro-sparkplug-host-state, components-ph-state, conformance-primary-host and 4 more. Differs from 2.2 and 3.0.
var _ = Describe("IN-STATE-04: the secondary roles register the retained OFFLINE Will and publish no STATE birth and no STATE death", Label(specificationLabel), func() {
	for _, role := range []string{"secondary_passive", "secondary_active"} {
		It("registers the retained OFFLINE Will on spBv1.0/STATE/<edge_node_id>, publishes no STATE birth and no STATE death on a clean stop, role "+role, func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings(role, wire.url())
			subscriber := inSessionSubscribe("spBv1.0/STATE/#")
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)

			connect := wire.connects()[0]
			Expect(connect.willTopic).To(Equal(settings.stateTopic()))
			Expect(connect.willPayload).To(Equal("OFFLINE"))
			Expect(connect.willRetain).To(BeTrue())
			Consistently(subscriber.liveCount, 2*time.Second).Should(BeZero())

			input.stop()
			wire.waitForDisconnect()
			Consistently(subscriber.liveCount, 2*time.Second).Should(BeZero())
			Expect(wire.ofType(mqttPacketPublish)).To(BeEmpty())
		})

		It("registers the Will on spBv1.0/STATE/ when identity.edge_node_id is empty, and the broker publishes it retained when the connection drops, role "+role, func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings(role, wire.url())
			settings.edgeNodeID = ""
			DeferCleanup(inSessionClearRetained, "spBv1.0/STATE/")
			subscriber := inSessionSubscribe("spBv1.0/STATE/#")
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)
			Expect(wire.connects()[0].willTopic).To(Equal("spBv1.0/STATE/"))

			wire.refuseConnections(true)
			wire.dropConnections()
			will := subscriber.waitFor(1)[0]
			Expect(will.topic).To(Equal("spBv1.0/STATE/"))
			Expect(will.payload).To(Equal("OFFLINE"))
			late := inSessionSubscribe("spBv1.0/STATE/")
			Expect(late.waitForRetained(1)[0].retained).To(BeTrue())
		})
	}
})

// Sparkplug 2.2 p.17 §7.5.1, p.60 §16.9; 3.0 host-topic-phid-birth-payload, host-topic-phid-birth-payload-timestamp, message-flow-phid-sparkplug-state-publish-payload and 3 more. Differs from 3.0 only (non-default setting).
var _ = Describe("IN-STATE-06: the STATE birth payload is the text ONLINE", Label(specificationLabel), func() {
	It("publishes the six bytes ONLINE as the STATE birth", func() {
		wire := inSessionWireToBroker()
		settings := newInputSettings("primary", wire.url())
		subscriber := inSessionSubscribe(settings.stateTopic())
		startInput(settings.yaml())

		Expect(subscriber.waitFor(1)[0].payload).To(Equal("ONLINE"))
		Expect(string(wire.publishesOn(settings.stateTopic())[0].packet.payload)).To(Equal("ONLINE"))
	})
})

// Sparkplug 2.2 p.17 §7.5.1; 3.0 host-topic-phid-birth-retain, host-topic-phid-birth-qos, operational-behavior-host-application-connect-birth-retained and 2 more. Differs from 2.2 and 3.0 (non-default setting).
var _ = Describe("IN-STATE-07: the STATE birth has retain false and QoS mqtt.qos", Label(specificationLabel), func() {
	for _, qos := range []int{0, 1, 2} {
		It(fmt.Sprintf("publishes the STATE birth with retain false and QoS %d, and the broker keeps no retained birth", qos), func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings("primary", wire.url())
			settings.qos = qos
			subscriber := inSessionSubscribe(settings.stateTopic())
			startInput(settings.yaml())

			birth := wire.waitForPublishes(settings.stateTopic(), 1)[0].packet
			Expect(inSessionRetained(birth)).To(BeFalse())
			Expect(inSessionQoS(birth)).To(Equal(byte(qos)))
			Expect(subscriber.waitFor(1)[0].qos).To(Equal(byte(qos)))

			late := inSessionSubscribe(settings.stateTopic())
			Consistently(late.count, time.Second).Should(BeZero())
		})
	}

	It("leaves the retained OFFLINE of an unclean stop on the broker while the host is online again", func() {
		wire := inSessionWireToBroker()
		settings := newInputSettings("primary", wire.url())
		subscriber := inSessionSubscribe(settings.stateTopic())
		startInput(settings.yaml())
		subscriber.waitFor(1)

		wire.dropConnections()
		Eventually(func() []string {
			var payloads []string
			for _, message := range subscriber.live() {
				payloads = append(payloads, message.payload)
			}
			return payloads
		}, 30*time.Second).Should(Equal([]string{"ONLINE", "OFFLINE", "ONLINE"}))

		late := inSessionSubscribe(settings.stateTopic())
		retained := late.waitForRetained(1)[0]
		Expect(retained.payload).To(Equal("OFFLINE"))
		Expect(retained.retained).To(BeTrue())
	})
})

// Sparkplug 2.2 no rule; 3.0 host-topic-phid-birth-sub-required, host-topic-phid-birth-required, payloads-state-subscribe and 3 more. Differs from 3.0 only.
var _ = Describe("IN-STATE-08: the primary host does not subscribe to its own STATE topic and does not answer a foreign OFFLINE", Label(specificationLabel), func() {
	It("subscribes only to its group topics and publishes no second birth after another client publishes OFFLINE on its STATE topic", func() {
		wire := inSessionWireToBroker()
		settings := newInputSettings("primary", wire.url())
		input := startInput(settings.yaml())
		wire.waitForPublishes(settings.stateTopic(), 1)
		Expect(wire.subscribeFilters(1)).To(Equal([]string{"spBv1.0/" + settings.groupID + "/#"}))

		other := connectTestClient(uniqueName("other"))
		token := other.Publish(settings.stateTopic(), 1, true, []byte("OFFLINE"))
		Expect(token.WaitTimeout(5 * time.Second)).To(BeTrue())
		DeferCleanup(inSessionClearRetained, settings.stateTopic())

		Consistently(func() int { return len(wire.publishesOn(settings.stateTopic())) }, 3*time.Second).Should(Equal(1))
		Expect(input.messages()).To(BeEmpty())
	})

	It("with subscription.groups [\"+\"] receives its own STATE topic, drops the messages in the topic parser and does not republish its birth", func() {
		clearRetainedSparkplugMessages()
		wire := inSessionWireToBroker()
		settings := newInputSettings("primary", wire.url())
		settings.groups = []string{"+"}
		input := startInput(settings.yaml())
		wire.waitForPublishes(settings.stateTopic(), 1)
		Expect(wire.subscribeFilters(1)).To(Equal([]string{"spBv1.0/+/#"}))

		other := connectTestClient(uniqueName("other"))
		publishTo(other, settings.stateTopic(), []byte("OFFLINE"))
		ignored := "Ignoring non-Sparkplug topic: " + settings.stateTopic()
		Eventually(func() int { return input.logs.count(ignored) }, 30*time.Second).Should(Equal(2))

		Consistently(func() int { return len(wire.publishesOn(settings.stateTopic())) }, 3*time.Second).Should(Equal(1))
		Expect(input.messagesWith("event_type", "state_change")).To(BeEmpty())
	})
})

// Sparkplug 2.2 no rule; 3.0 operational-behavior-host-application-termination, operational-behavior-host-application-death-payload, operational-behavior-host-application-death-qos and 3 more. Differs from 3.0 only (non-default setting).
var _ = Describe("IN-STATE-09: on a clean shutdown the primary host publishes OFFLINE with QoS mqtt.qos and retain false, then disconnects", Label(specificationLabel), func() {
	for _, qos := range []int{0, 1, 2} {
		It(fmt.Sprintf("publishes the text OFFLINE with retain false and QoS %d, then sends DISCONNECT", qos), func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings("primary", wire.url())
			settings.qos = qos
			subscriber := inSessionSubscribe(settings.stateTopic())
			input := startInput(settings.yaml())
			subscriber.waitFor(1)

			input.stop()
			disconnects := wire.waitForDisconnect()
			publishes := wire.publishesOn(settings.stateTopic())
			Expect(publishes).To(HaveLen(2))
			death := publishes[1].packet
			Expect(string(death.payload)).To(Equal("OFFLINE"))
			Expect(inSessionRetained(death)).To(BeFalse())
			Expect(inSessionQoS(death)).To(Equal(byte(qos)))
			Expect(disconnects[0].at).To(BeTemporally(">=", publishes[1].at))

			received := subscriber.waitFor(2)
			Expect(received[1].payload).To(Equal("OFFLINE"))
			late := inSessionSubscribe(settings.stateTopic())
			Consistently(late.count, time.Second).Should(BeZero())
		})
	}

	It("waits up to 5 seconds for an unacknowledged OFFLINE and then sends DISCONNECT", func() {
		proxy := newFaultProxy()
		var holdPubacks atomic.Bool
		never := make(chan struct{})
		proxy.setBrokerRule(func(_ int, packet mqttPacket) (<-chan struct{}, []byte) {
			if packet.head.packetType == mqttPacketPuback && holdPubacks.Load() {
				return never, nil
			}
			return nil, nil
		})
		wire := inSessionWireToProxy(proxy)
		settings := newInputSettings("primary", wire.url())
		input := startInput(settings.yaml())
		wire.waitForPublishes(settings.stateTopic(), 1)
		Eventually(func() string { return input.logs.text() }, 10*time.Second).Should(ContainSubstring("Published STATE ONLINE"))

		holdPubacks.Store(true)
		input.stop()
		disconnects := wire.waitForDisconnect()
		death := wire.publishesOn(settings.stateTopic())[1]
		Expect(string(death.packet.payload)).To(Equal("OFFLINE"))
		waited := disconnects[0].at.Sub(death.at)
		Expect(waited).To(BeNumerically(">=", 4900*time.Millisecond))
		Expect(waited).To(BeNumerically("<", 6500*time.Millisecond))
		AddReportEntry("OFFLINE to DISCONNECT with the PUBACK held back", waited.String())
	})

	It("sends DISCONNECT less than 1 second after an OFFLINE that the broker acknowledges", func() {
		wire := inSessionWireToBroker()
		settings := newInputSettings("primary", wire.url())
		input := startInput(settings.yaml())
		wire.waitForPublishes(settings.stateTopic(), 1)

		input.stop()
		disconnects := wire.waitForDisconnect()
		death := wire.publishesOn(settings.stateTopic())[1]
		waited := disconnects[0].at.Sub(death.at)
		Expect(waited).To(BeNumerically("<", time.Second))
		AddReportEntry("OFFLINE to DISCONNECT with the PUBACK delivered", waited.String())
	})
})

// read backoff of benthos v4.85.0 internal/component/input/async_reader.go, randomized by cenkalti/backoff v4.3.0
const (
	inSessionReadBackoffInitial       = 100 * time.Millisecond
	inSessionReadBackoffMultiplier    = 1.5
	inSessionReadBackoffMax           = time.Second
	inSessionReadBackoffRandomization = 0.5
	// time.After never fires early, so the margin covers only the float-to-Duration rounding
	inSessionReadBackoffMargin = 5 * time.Millisecond
)

// inSessionMinimumReadBackoff sums the shortest randomized waits of the first count read backoffs.
func inSessionMinimumReadBackoff(count int) time.Duration {
	var total time.Duration
	interval := inSessionReadBackoffInitial
	for range count {
		total += time.Duration(float64(interval) * (1 - inSessionReadBackoffRandomization))
		interval = min(time.Duration(float64(interval)*inSessionReadBackoffMultiplier), inSessionReadBackoffMax)
	}
	return total
}

// Sparkplug: not covered.
var _ = Describe("IN-STATE-10: the input does not process STATE messages of other hosts", Label(specificationLabel), func() {
	for _, role := range inSessionRoles {
		It("drops spBv1.0/STATE/<id> in the topic parser and never receives STATE/<id>, role "+role, func() {
			clearRetainedSparkplugMessages()
			wire := inSessionWireToBroker()
			settings := newInputSettings(role, wire.url())
			settings.groups = []string{"+"}
			otherHost := uniqueName("otherhost")
			input := startInput(settings.yaml())
			input.waitForLog(settings.subscribedLog("+"))
			Expect(wire.subscribeFilters(1)).To(Equal([]string{"spBv1.0/+/#"}))

			other := connectTestClient(uniqueName("other"))
			publishTo(other, "spBv1.0/STATE/"+otherHost, []byte("ONLINE"))
			publishTo(other, "STATE/"+otherHost, []byte("ONLINE"))
			publishTo(other, settings.nodeTopic("NBIRTH", "marker"), sparkplugPayload(0, longMetric("temperature", 1, 20)))
			input.waitForMessageWith("spb_edge_node_id", "marker")

			input.waitForLog("Ignoring non-Sparkplug topic: spBv1.0/STATE/" + otherHost)
			Expect(input.logs.text()).NotTo(ContainSubstring(pluginLogText("received message on topic ") + "STATE/" + otherHost))
			Expect(input.messagesWith("event_type", "state_change")).To(BeEmpty())
			Expect(input.messagesWith("spb_edge_node_id", otherHost)).To(BeEmpty())
		})
	}

	// not a requirement: an empty batch from ReadBatch makes Benthos wait its read backoff before the next read
	It("delays the next message by the Benthos read backoff for each dropped STATE message", func() {
		const stateMessages = 6
		clearRetainedSparkplugMessages()
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		settings.groups = []string{"+"}
		input := startInput(settings.yaml())
		input.waitForLog(settings.subscribedLog("+"))
		other := connectTestClient(uniqueName("other"))

		started := time.Now()
		publishTo(other, settings.nodeTopic("NBIRTH", "before"), sparkplugPayload(0, longMetric("temperature", 1, 20)))
		input.waitForMessageWith("spb_edge_node_id", "before")
		withoutStateMessages := time.Since(started)

		started = time.Now()
		for range stateMessages {
			publishTo(other, "spBv1.0/STATE/"+uniqueName("otherhost"), []byte("ONLINE"))
		}
		publishTo(other, settings.nodeTopic("NBIRTH", "after"), sparkplugPayload(0, longMetric("temperature", 1, 20)))
		input.waitForMessageWith("spb_edge_node_id", "after")
		afterStateMessages := time.Since(started)

		Expect(withoutStateMessages).To(BeNumerically("<", 500*time.Millisecond))
		minimum := inSessionMinimumReadBackoff(stateMessages)
		Expect(afterStateMessages).To(BeNumerically(">=", minimum-inSessionReadBackoffMargin),
			"at least %d read backoffs of together %s", stateMessages, minimum)
		AddReportEntry("NBIRTH latency without STATE messages", withoutStateMessages.String())
		AddReportEntry("NBIRTH latency after six STATE messages", afterStateMessages.String())
	})
})

// Sparkplug 2.2 p.17 §7.5, p.10 §4.1; 3.0 operational-behavior-host-application-host-id. Differs from 2.2 only.
var _ = Describe("IN-STATE-11: the host ID is identity.edge_node_id in every role, checked only by the primary and only for being empty", Label(specificationLabel), func() {
	It("refuses to start the primary role with an empty identity.edge_node_id", func() {
		settings := newInputSettings("primary", "tcp://"+brokerAddress())
		settings.edgeNodeID = ""
		err := inSessionStartError(settings.yaml())
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("edge_node_id is required for Primary Host role"))
	})

	for _, role := range []string{"secondary_passive", "secondary_active"} {
		It("starts and connects the role "+role+" with an empty identity.edge_node_id", func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings(role, wire.url())
			settings.edgeNodeID = ""
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)
			Expect(wire.connects()[0].willTopic).To(Equal("spBv1.0/STATE/"))
		})
	}

	for _, role := range inSessionRoles {
		for _, wildcard := range []string{"+", "#"} {
			It(fmt.Sprintf("sends a CONNECT with the Will topic spBv1.0/STATE/host%shost and never connects, role %s", wildcard, role), func() {
				wire := inSessionWireToBroker()
				settings := newInputSettings(role, wire.url())
				settings.edgeNodeID = uniqueName("host") + wildcard + "host"
				rejectedBefore := inSessionBrokerRejections()
				input := startInput(settings.yaml())

				connect := wire.waitForConnects(2)[0]
				Expect(connect.willTopic).To(Equal("spBv1.0/STATE/" + settings.edgeNodeID))
				Consistently(input.logs.text, 3*time.Second).ShouldNot(ContainSubstring(pluginLogText("Subscribed to Sparkplug topic")))
				Expect(input.logs.text()).NotTo(ContainSubstring(pluginLogText("Successfully connected to Sparkplug MQTT broker")))
				Expect(input.logs.text()).To(ContainSubstring("Failed to connect to sparkplug_b"))
				Expect(inSessionBrokerRejections()).To(BeNumerically(">=", rejectedBefore+2))
			})
		}
	}

	for _, role := range inSessionRoles {
		It("uses a host ID with / as additional topic levels, role "+role, func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings(role, wire.url())
			settings.edgeNodeID = uniqueName("site") + "/" + uniqueName("host")
			subscriber := inSessionSubscribe("spBv1.0/STATE/#")
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)

			Expect(wire.connects()[0].willTopic).To(Equal("spBv1.0/STATE/" + settings.edgeNodeID))
			if role != "primary" {
				return
			}
			birth := subscriber.waitFor(1)[0]
			Expect(birth.topic).To(Equal("spBv1.0/STATE/" + settings.edgeNodeID))
			Expect(strings.Split(birth.topic, "/")).To(HaveLen(4))
		})
	}
})

// inSessionBrokerRejections counts connections Mosquitto closed for an invalid packet; that log line names no client ID.
func inSessionBrokerRejections() int {
	return strings.Count(brokerContainerLogs(), "disconnected: bad socket read/write: Invalid input")
}

// --- Commands and rebirth --------------------------------------------------

// Sparkplug 2.2 p.17 §7.6, p.60 §16.5, p.66 §17.5., p.46 §15.1.1, p.66; 3.0 topics-ncmd-topic, topics-ncmd-timestamp, topics-ncmd-payload and 10 more. Same as 2.2 and 3.0.
var _ = Describe("IN-CMD-01: the rebirth request NCMD", Label(specificationLabel), func() {
	for _, role := range []string{"secondary_active", "primary"} {
		It("is an NCMD on spBv1.0/<group>/NCMD/<node> with a payload timestamp, no seq, and one metric Node Control/Rebirth = true without alias and metric timestamp, role "+role, func() {
			settings := newInputSettings(role, "tcp://"+brokerAddress())
			ncmdTopic := settings.nodeTopic("NCMD", "node1")
			subscriber := inSessionSubscribe("spBv1.0/" + settings.groupID + "/NCMD/#")
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)

			before := uint64(time.Now().UnixMilli())
			inSessionPublishDiscoveryTrigger(settings, "node1")
			request := subscriber.waitFor(1)[0]
			Expect(request.topic).To(Equal(ncmdTopic))

			payload := decodeSparkplug([]byte(request.payload))
			Expect(payload.Timestamp).NotTo(BeNil())
			Expect(payload.GetTimestamp()).To(BeNumerically(">=", before))
			Expect(payload.GetTimestamp()).To(BeNumerically("<=", uint64(time.Now().UnixMilli())))
			Expect(payload.Seq).To(BeNil())
			Expect(payload.Metrics).To(HaveLen(1))
			metric := payload.Metrics[0]
			Expect(metric.GetName()).To(Equal("Node Control/Rebirth"))
			Expect(metric.GetValue()).To(BeAssignableToTypeOf(&sparkplugb.Payload_Metric_BooleanValue{}))
			Expect(metric.GetBooleanValue()).To(BeTrue())
			Expect(metric.Alias).To(BeNil())
			Expect(metric.Timestamp).To(BeNil())
		})
	}
})

// Sparkplug 2.2 p.66 §17.5; 3.0 payloads-metric-datatype-not-req. Differs from 3.0 only (SHOULD, non-default setting).
var _ = Describe("IN-CMD-02: the rebirth metric carries the datatype Boolean", Label(specificationLabel), func() {
	It("sets datatype 11 (Boolean) on Node Control/Rebirth", func() {
		settings := newInputSettings("secondary_active", "tcp://"+brokerAddress())
		subscriber := inSessionSubscribe(settings.nodeTopic("NCMD", "node1"))
		input := startInput(settings.yaml())
		inSessionWaitForSubscribed(input, settings)

		inSessionPublishDiscoveryTrigger(settings, "node1")
		payload := decodeSparkplug([]byte(subscriber.waitFor(1)[0].payload))
		Expect(payload.Metrics[0].Datatype).NotTo(BeNil())
		Expect(payload.Metrics[0].GetDatatype()).To(Equal(uint32(11)))
	})
})

// Sparkplug 2.2 no rule; 3.0 topics-ncmd-mqtt, payloads-ncmd-qos. Differs from 3.0 only (non-default setting).
var _ = Describe("IN-CMD-03: the rebirth NCMD has QoS mqtt.qos (default 1) and retain false", Label(specificationLabel), func() {
	for _, qos := range []int{0, 1, 2} {
		It(fmt.Sprintf("publishes the rebirth request with QoS %d and retain false", qos), func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings("secondary_active", wire.url())
			settings.qos = qos
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)

			inSessionPublishDiscoveryTrigger(settings, "node1")
			request := wire.waitForPublishes(settings.nodeTopic("NCMD", "node1"), 1)[0].packet
			Expect(inSessionQoS(request)).To(Equal(byte(qos)))
			Expect(inSessionRetained(request)).To(BeFalse())
		})
	}

	It("publishes the rebirth request with QoS 1 when mqtt.qos is not set", func() {
		wire := inSessionWireToBroker()
		settings := newInputSettings("primary", wire.url())
		input := startInput(inSessionYAMLWithout(settings, inSessionQoSLine(settings)))
		inSessionWaitForSubscribed(input, settings)

		inSessionPublishDiscoveryTrigger(settings, "node1")
		request := wire.waitForPublishes(settings.nodeTopic("NCMD", "node1"), 1)[0].packet
		Expect(inSessionQoS(request)).To(Equal(byte(1)))
		Expect(inSessionRetained(request)).To(BeFalse())
	})
})

// Sparkplug 2.2 p.19 §8, p.28 §9.1; 3.0 no tck-id. Differs from 3.0 only (SHOULD, non-default setting).
var _ = Describe("IN-CMD-04: secondary_active and primary send rebirth requests, secondary_passive sends none", Label(specificationLabel), func() {
	for _, role := range inSessionRoles {
		It("handles a discovery, a sequence-gap and an unresolved-alias trigger, role "+role, func() {
			wire := inSessionWireToBroker()
			settings := newInputSettings(role, wire.url())
			subscriber := inSessionSubscribe("spBv1.0/" + settings.groupID + "/NCMD/#")
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)

			edge := connectTestClient(uniqueName("edge"))
			publishTo(edge, settings.nodeTopic("NDATA", "discovered"), sparkplugPayload(1, longMetric("temperature", 7, 20)))
			publishTo(edge, settings.nodeTopic("NBIRTH", "gapped"), sparkplugPayload(0, longMetric("temperature", 7, 20)))
			publishTo(edge, settings.nodeTopic("NDATA", "gapped"), sparkplugPayload(5, longMetric("", 7, 21)))
			publishTo(edge, settings.nodeTopic("NBIRTH", "aliased"), sparkplugPayload(0, longMetric("temperature", 7, 20)))
			publishTo(edge, settings.nodeTopic("NDATA", "aliased"), sparkplugPayload(1, longMetric("", 99, 21)))
			input.waitForMessageWith("spb_metric_name", "alias_99")

			if !inSessionSendsRebirths(role) {
				Consistently(subscriber.liveCount, 3*time.Second).Should(BeZero())
				Expect(wire.ofType(mqttPacketPublish)).To(BeEmpty())
				Expect(input.counter("rebirths_suppressed")).To(Equal(3.0))
				Expect(input.counter("rebirths_requested")).To(BeZero())
				return
			}
			Eventually(func() []string {
				var topics []string
				for _, message := range subscriber.live() {
					topics = append(topics, message.topic)
				}
				return topics
			}, 10*time.Second).Should(ConsistOf(
				settings.nodeTopic("NCMD", "discovered"),
				settings.nodeTopic("NCMD", "gapped"),
				settings.nodeTopic("NCMD", "aliased"),
			))
			Eventually(func() float64 { return input.counter("rebirths_requested") }, 10*time.Second).Should(Equal(3.0))
		})
	}
})

// Sparkplug: not covered.
var _ = Describe("IN-CMD-05: NCMD and DCMD messages are emitted as one message per metric with UMH metadata", Label(specificationLabel), func() {
	for _, role := range inSessionRoles {
		It("emits each metric of a foreign NCMD and DCMD, except a NaN Double that IN-VAL-01 drops, role "+role, func() {
			settings := newInputSettings(role, "tcp://"+brokerAddress())
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)

			host := connectTestClient(uniqueName("host"))
			publishTo(host, settings.nodeTopic("NCMD", "node1"), sparkplugPayload(0,
				longMetric("setpoint", 1, 42), inSessionStringMetric("mode", "auto"), inSessionDoubleMetric("broken", math.NaN())))
			publishTo(host, settings.nodeTopic("DCMD", "node1")+"/dev1", sparkplugPayload(0,
				longMetric("speed", 2, 7), inSessionStringMetric("direction", "left")))
			input.waitForMessageWith("spb_metric_name", "direction")
			input.waitForLog("Failed to marshal metric value")

			commands := append(input.messagesWith("spb_message_type", "NCMD"), input.messagesWith("spb_message_type", "DCMD")...)
			var tags []string
			for _, message := range commands {
				Expect(metadataOf(message, "umh_conversion_status")).To(Equal("success"))
				Expect(metadataOf(message, "umh_location_path")).NotTo(BeEmpty())
				tags = append(tags, metadataOf(message, "spb_message_type")+":"+metadataOf(message, "umh_tag_name"))
			}
			Expect(tags).To(ConsistOf("NCMD:setpoint", "NCMD:mode", "DCMD:speed", "DCMD:direction"))
			Expect(input.messagesWith("spb_metric_name", "broken")).To(BeEmpty())
		})
	}

	for _, role := range []string{"secondary_active", "primary"} {
		It("emits its own rebirth request with umh_virtual_path Node_Control and umh_tag_name Rebirth under the edge node's location path, role "+role, func() {
			settings := newInputSettings(role, "tcp://"+brokerAddress())
			input := startInput(settings.yaml())
			inSessionWaitForSubscribed(input, settings)

			inSessionPublishDiscoveryTrigger(settings, "node1")
			data := input.waitForMessageWith("spb_message_type", "NDATA")
			request := input.waitForMessageWith("spb_message_type", "NCMD")
			Expect(metadataOf(request, "spb_edge_node_id")).To(Equal("node1"))
			Expect(metadataOf(request, "umh_virtual_path")).To(Equal("Node_Control"))
			Expect(metadataOf(request, "umh_tag_name")).To(Equal("Rebirth"))
			Expect(metadataOf(request, "umh_location_path")).To(Equal(metadataOf(data, "umh_location_path")))
			Expect(input.messagesWith("spb_message_type", "NCMD")).To(HaveLen(1))
		})
	}
})
