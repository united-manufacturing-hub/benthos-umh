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

// Harness for the tests of sparkplug_plugin/SPECIFICATION.md. Each test runs the
// real sparkplug_b input or output in a Benthos stream against the Mosquitto
// broker that `make test-sparkplug-specification` starts. Two parts observe the
// traffic: an observer client subscribed on the broker, and a proxy between the
// plugin and the broker that records each packet in the order the plugin wrote
// it. The proxy also creates the conditions that the specification marks as
// timing-dependent: it drops connections, refuses reconnects, withholds
// acknowledgements, rewrites a SUBACK and stops reading from the plugin. A test
// asserts what the plugin does today, as the specification states it.

package sparkplug_plugin_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	_ "github.com/redpanda-data/connect/v4/public/components/prometheus"
	"google.golang.org/protobuf/proto"

	_ "github.com/united-manufacturing-hub/benthos-umh/sparkplug_plugin"
	sparkplugb "github.com/united-manufacturing-hub/benthos-umh/sparkplug_plugin/sparkplugb"
)

const specificationLabel = "specification"

const (
	mqttPacketConnect   byte = 1
	mqttPacketPublish   byte = 3
	mqttPacketPuback    byte = 4
	mqttPacketSubscribe byte = 8
	mqttPacketSuback    byte = 9
)

// the plugin writes a packet of this size slower than the socket buffers of
// both proxy ends can take it (macOS caps each at 4 MiB), so a proxy that stops
// reading leaves the plugin inside the write
const blockingValueSize = 24 << 20

func brokerAddress() string {
	address, found := os.LookupEnv("SPARKPLUG_SPEC_BROKER")
	if !found {
		Fail("could not set the test up: SPARKPLUG_SPEC_BROKER is not set: run the suite with make test-sparkplug-specification")
	}
	return address
}

func brokerContainerLogs() string {
	container, found := os.LookupEnv("SPARKPLUG_SPEC_CONTAINER")
	if !found {
		Fail("could not set the test up: SPARKPLUG_SPEC_CONTAINER is not set: run the suite with make test-sparkplug-specification")
	}
	output, err := exec.Command("docker", "logs", container).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: docker logs %s failed: %s", container, output)
	return string(output)
}

func uniqueName(prefix string) string {
	return prefix + uuid.NewString()[:8]
}

// --- Log capture -----------------------------------------------------------

type logRecorder struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (r *logRecorder) Write(line []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buffer.Write(line)
}

func (r *logRecorder) text() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buffer.String()
}

func (r *logRecorder) count(substring string) int {
	return strings.Count(r.text(), substring)
}

// printOnFailure writes the end of the plugin log to the spec report when the
// spec failed.
func (r *logRecorder) printOnFailure() {
	if !CurrentSpecReport().Failed() {
		return
	}
	text := r.text()
	if len(text) > 30000 {
		text = text[len(text)-30000:]
	}
	GinkgoWriter.Printf("plugin log:\n%s\n", text)
}

func newRecordingLogger(recorder *logRecorder) *slog.Logger {
	return slog.New(slog.NewTextHandler(recorder, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// --- Observer on the broker ------------------------------------------------

type observedMessage struct {
	Topic    string
	Payload  []byte
	Retained bool
}

type observer struct {
	client   mqtt.Client
	mu       sync.Mutex
	received []observedMessage
}

func newObserver(filters ...string) *observer {
	o := &observer{}
	o.client = connectTestClient(uniqueName("observer"))
	for _, filter := range filters {
		token := o.client.Subscribe(filter, 1, o.record)
		Expect(token.WaitTimeout(5*time.Second)).To(BeTrue(), "could not set the test up: the observer got no SUBACK for %s", filter)
		Expect(token.Error()).NotTo(HaveOccurred(), "could not set the test up: the observer could not subscribe to %s", filter)
	}
	return o
}

func (o *observer) record(_ mqtt.Client, message mqtt.Message) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.received = append(o.received, observedMessage{
		Topic:    message.Topic(),
		Payload:  message.Payload(),
		Retained: message.Retained(),
	})
}

func (o *observer) all() []observedMessage {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]observedMessage(nil), o.received...)
}

func (o *observer) onTopic(topic string) []observedMessage {
	var matching []observedMessage
	for _, message := range o.all() {
		if message.Topic == topic {
			matching = append(matching, message)
		}
	}
	return matching
}

func (o *observer) waitForTopic(topic string, count int) []observedMessage {
	Eventually(func() int { return len(o.onTopic(topic)) }, 30*time.Second, 20*time.Millisecond).
		Should(BeNumerically(">=", count), "messages on %s", topic)
	return o.onTopic(topic)
}

// topics lists the topics in the order the observer received them.
func (o *observer) topics() []string {
	var topics []string
	for _, message := range o.all() {
		topics = append(topics, message.Topic)
	}
	return topics
}

// --- Test clients that publish directly to the broker ----------------------

// clearRetainedSparkplugMessages removes every retained message under
// spBv1.0/# that earlier specs left on the broker. Mosquitto sends the retained
// messages of a subscription before any message published after the SUBACK, so
// the marker ends the wait.
func clearRetainedSparkplugMessages() {
	marker := "spBv1.0/" + uniqueName("marker") + "/NDATA/marker"
	collector := newObserver("spBv1.0/#")
	cleaner := connectTestClient(uniqueName("cleaner"))
	publishTo(cleaner, marker, []byte("marker"))
	collector.waitForTopic(marker, 1)
	for _, message := range collector.all() {
		if !message.Retained {
			continue
		}
		token := cleaner.Publish(message.Topic, 1, true, []byte{})
		Expect(token.WaitTimeout(5*time.Second)).To(BeTrue(), "could not set the test up: clearing the retained message on %s", message.Topic)
		Expect(token.Error()).NotTo(HaveOccurred(), "could not set the test up: clearing the retained message on %s", message.Topic)
	}
}

// connectTestClient fails the spec in its cleanup when the client lost its
// broker connection, because every absence check on it would then pass.
func connectTestClient(clientID string) mqtt.Client {
	var lost atomic.Pointer[error]
	options := mqtt.NewClientOptions().
		AddBroker("tcp://" + brokerAddress()).
		SetClientID(clientID).
		SetAutoReconnect(false).
		SetConnectTimeout(5 * time.Second).
		SetConnectionLostHandler(func(_ mqtt.Client, err error) { lost.Store(&err) })
	client := mqtt.NewClient(options)
	token := client.Connect()
	Expect(token.WaitTimeout(5*time.Second)).To(BeTrue(), "could not set the test up: test client %s got no CONNACK from the broker at %s", clientID, brokerAddress())
	Expect(token.Error()).NotTo(HaveOccurred(), "could not set the test up: test client %s could not connect", clientID)
	DeferCleanup(client.Disconnect, uint(100))
	DeferCleanup(func() {
		if lostError := lost.Load(); lostError != nil {
			Fail(fmt.Sprintf("could not set the test up: test client %s lost its broker connection during the test: %v", clientID, *lostError))
		}
	})
	return client
}

func publishTo(client mqtt.Client, topic string, payload []byte) {
	token := client.Publish(topic, 1, false, payload)
	Expect(token.WaitTimeout(5*time.Second)).To(BeTrue(), "could not set the test up: no PUBACK for the test publish on %s", topic)
	Expect(token.Error()).NotTo(HaveOccurred(), "could not set the test up: the test publish on %s failed", topic)
}

func sparkplugPayload(seq uint64, metrics ...*sparkplugb.Payload_Metric) []byte {
	timestamp := uint64(time.Now().UnixMilli())
	payload := &sparkplugb.Payload{Timestamp: &timestamp, Seq: &seq, Metrics: metrics}
	encoded, err := proto.Marshal(payload)
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: encoding the test payload")
	return encoded
}

func longMetric(name string, alias uint64, value uint64) *sparkplugb.Payload_Metric {
	datatype := uint32(4) // Int64
	metric := &sparkplugb.Payload_Metric{
		Alias:    &alias,
		Datatype: &datatype,
		Value:    &sparkplugb.Payload_Metric_LongValue{LongValue: value},
	}
	if name != "" {
		metric.Name = &name
	}
	return metric
}

func rebirthRequestPayload() []byte {
	name := "Node Control/Rebirth"
	datatype := uint32(11) // Boolean
	timestamp := uint64(time.Now().UnixMilli())
	payload := &sparkplugb.Payload{
		Timestamp: &timestamp,
		Metrics: []*sparkplugb.Payload_Metric{{
			Name:     &name,
			Datatype: &datatype,
			Value:    &sparkplugb.Payload_Metric_BooleanValue{BooleanValue: true},
		}},
	}
	encoded, err := proto.Marshal(payload)
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: encoding the rebirth request")
	return encoded
}

func decodeSparkplug(raw []byte) *sparkplugb.Payload {
	// proto.Unmarshal turns an empty slice into an empty payload whose getters return 0
	Expect(raw).NotTo(BeEmpty(), "the Sparkplug payload is empty; the proxy records no payload of 1 MiB or more")
	var payload sparkplugb.Payload
	Expect(proto.Unmarshal(raw, &payload)).To(Succeed())
	return &payload
}

func metricNamed(payload *sparkplugb.Payload, name string) *sparkplugb.Payload_Metric {
	for _, metric := range payload.Metrics {
		if metric.GetName() == name {
			return metric
		}
	}
	return nil
}

func metricNames(payload *sparkplugb.Payload) []string {
	var names []string
	for _, metric := range payload.Metrics {
		names = append(names, metric.GetName())
	}
	return names
}

func isRebirthRequest(raw []byte) bool {
	var payload sparkplugb.Payload
	if proto.Unmarshal(raw, &payload) != nil {
		return false
	}
	return metricNamed(&payload, "Node Control/Rebirth") != nil
}

// --- MQTT packet framing for the proxy -------------------------------------

type packetHead struct {
	packetType      byte
	flags           byte
	remainingLength int
	topic           string
}

type mqttPacket struct {
	head     packetHead
	raw      []byte
	packetID uint16
	payload  []byte
}

func readRemainingLength(reader io.Reader, encoded *bytes.Buffer) (int, error) {
	length := 0
	multiplier := 1
	single := make([]byte, 1)
	for range 4 {
		if _, err := io.ReadFull(reader, single); err != nil {
			return 0, err
		}
		encoded.WriteByte(single[0])
		length += int(single[0]&0x7f) * multiplier
		if single[0]&0x80 == 0 {
			return length, nil
		}
		multiplier *= 128
	}
	return 0, errors.New("malformed remaining length")
}

// readPacketHead reads the fixed header and, for a PUBLISH, the topic. The
// bytes read so far are kept in consumed.
func readPacketHead(reader io.Reader) (packetHead, *bytes.Buffer, error) {
	consumed := &bytes.Buffer{}
	first := make([]byte, 1)
	if _, err := io.ReadFull(reader, first); err != nil {
		return packetHead{}, nil, err
	}
	consumed.WriteByte(first[0])
	remainingLength, err := readRemainingLength(reader, consumed)
	if err != nil {
		return packetHead{}, nil, err
	}
	head := packetHead{packetType: first[0] >> 4, flags: first[0] & 0x0f, remainingLength: remainingLength}
	if head.packetType != mqttPacketPublish {
		return head, consumed, nil
	}
	topicLength := make([]byte, 2)
	if _, err := io.ReadFull(reader, topicLength); err != nil {
		return packetHead{}, nil, err
	}
	topic := make([]byte, binary.BigEndian.Uint16(topicLength))
	if _, err := io.ReadFull(reader, topic); err != nil {
		return packetHead{}, nil, err
	}
	consumed.Write(topicLength)
	consumed.Write(topic)
	head.topic = string(topic)
	return head, consumed, nil
}

func readPacketRest(reader io.Reader, head packetHead, consumed *bytes.Buffer) (mqttPacket, error) {
	rest := make([]byte, head.remainingLength-bodyBytesRead(head))
	if _, err := io.ReadFull(reader, rest); err != nil {
		return mqttPacket{}, err
	}
	consumed.Write(rest)
	packet := mqttPacket{head: head, raw: consumed.Bytes()}
	body := packet.raw[len(packet.raw)-head.remainingLength:]
	switch head.packetType {
	case mqttPacketPublish:
		afterTopic := body[2+len(head.topic):]
		qos := (head.flags >> 1) & 0x03
		if qos > 0 {
			packet.packetID = binary.BigEndian.Uint16(afterTopic[:2])
			afterTopic = afterTopic[2:]
		}
		packet.payload = afterTopic
	case mqttPacketPuback, mqttPacketSubscribe, mqttPacketSuback:
		packet.packetID = binary.BigEndian.Uint16(body[:2])
	}
	return packet, nil
}

// bodyBytesRead returns how many bytes after the fixed header readPacketHead
// has consumed: the topic of a PUBLISH, nothing else.
func bodyBytesRead(head packetHead) int {
	if head.packetType != mqttPacketPublish {
		return 0
	}
	return 2 + len(head.topic)
}

func connectPacketClientID(packet mqttPacket) string {
	body := packet.raw[len(packet.raw)-packet.head.remainingLength:]
	protocolNameLength := int(binary.BigEndian.Uint16(body[:2]))
	// protocol name, protocol level, connect flags, keep alive
	offset := 2 + protocolNameLength + 1 + 1 + 2
	clientIDLength := int(binary.BigEndian.Uint16(body[offset : offset+2]))
	return string(body[offset+2 : offset+2+clientIDLength])
}

// --- Fault-injecting proxy -------------------------------------------------

type proxyEvent struct {
	connection int
	fromPlugin bool
	packetType byte
	topic      string
	packetID   uint16
	duplicate  bool
	payload    []byte
	swallowed  bool
	// held: a broker rule withheld the packet; released: the held packet was
	// written to the plugin; replaced: a broker rule replaced its bytes
	held     bool
	released bool
	replaced bool
	clientID string
}

type pluginAction int

const (
	forwardPacket pluginAction = iota
	swallowPacket
	stopReadingConnection
)

// pluginPacketRule decides about a packet the plugin wrote, after its head.
type pluginPacketRule func(connection int, head packetHead) pluginAction

// brokerPacketRule may hold a packet from the broker until a channel closes,
// while later packets pass, and may replace the packet's bytes.
type brokerPacketRule func(connection int, packet mqttPacket) (hold <-chan struct{}, replacement []byte)

type proxiedConnection struct {
	index   int
	plugin  net.Conn
	broker  net.Conn
	writeMu sync.Mutex
	closed  chan struct{}
	once    sync.Once
}

func (c *proxiedConnection) close() {
	c.once.Do(func() {
		if tcp, ok := c.plugin.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		_ = c.plugin.Close()
		_ = c.broker.Close()
		close(c.closed)
	})
}

type faultProxy struct {
	listener      net.Listener
	brokerAddress string

	mu          sync.Mutex
	connections []*proxiedConnection
	refusing    bool
	pluginRule  pluginPacketRule
	brokerRule  brokerPacketRule
	recorded    []proxyEvent
	dialErrors  []error
	stopReading chan int
}

func newFaultProxy() *faultProxy {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: the proxy cannot listen")
	proxy := &faultProxy{listener: listener, brokerAddress: brokerAddress(), stopReading: make(chan int, 16)}
	go proxy.accept()
	DeferCleanup(proxy.shutdown)
	DeferCleanup(func() {
		if CurrentSpecReport().Failed() {
			GinkgoWriter.Printf("proxy packets:\n%s\n", describeEvents(proxy.events()))
		}
	})
	// the accept goroutine records a failed dial instead of calling Fail, which
	// outside the spec goroutine needs GinkgoRecover and can outlive the spec
	DeferCleanup(proxy.expectBrokerReached)
	return proxy
}

func (p *faultProxy) expectBrokerReached() {
	p.mu.Lock()
	dialErrors := append([]error(nil), p.dialErrors...)
	p.mu.Unlock()
	Expect(dialErrors).To(BeEmpty(), "could not set the test up: the proxy could not reach the broker and closed the plugin's connection")
}

func (p *faultProxy) url() string {
	return "tcp://" + p.listener.Addr().String()
}

func (p *faultProxy) shutdown() {
	p.mu.Lock()
	p.refusing = true
	p.mu.Unlock()
	_ = p.listener.Close()
	p.dropConnections()
}

func (p *faultProxy) accept() {
	for {
		plugin, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		refusing := p.refusing
		p.mu.Unlock()
		if refusing {
			if tcp, ok := plugin.(*net.TCPConn); ok {
				_ = tcp.SetLinger(0)
			}
			_ = plugin.Close()
			continue
		}
		broker, err := net.Dial("tcp", p.brokerAddress)
		if err != nil {
			GinkgoWriter.Printf("could not set the test up: the proxy could not reach the broker: %v\n", err)
			p.mu.Lock()
			p.dialErrors = append(p.dialErrors, err)
			p.mu.Unlock()
			_ = plugin.Close()
			continue
		}
		p.mu.Lock()
		connection := &proxiedConnection{
			index:  len(p.connections) + 1,
			plugin: plugin,
			broker: broker,
			closed: make(chan struct{}),
		}
		p.connections = append(p.connections, connection)
		p.mu.Unlock()
		go p.forwardFromPlugin(connection)
		go p.forwardFromBroker(connection)
	}
}

func (p *faultProxy) record(event proxyEvent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recorded = append(p.recorded, event)
}

func (p *faultProxy) eventFor(connection int, fromPlugin bool, packet mqttPacket) proxyEvent {
	event := proxyEvent{
		connection: connection,
		fromPlugin: fromPlugin,
		packetType: packet.head.packetType,
		topic:      packet.head.topic,
		packetID:   packet.packetID,
		duplicate:  packet.head.packetType == mqttPacketPublish && packet.head.flags&0x08 != 0,
	}
	if len(packet.payload) < 1<<20 {
		event.payload = packet.payload
	}
	if packet.head.packetType == mqttPacketConnect {
		event.clientID = connectPacketClientID(packet)
	}
	return event
}

func (p *faultProxy) forwardFromPlugin(connection *proxiedConnection) {
	defer connection.close()
	for {
		head, consumed, err := readPacketHead(connection.plugin)
		if err != nil {
			return
		}
		p.mu.Lock()
		rule := p.pluginRule
		p.mu.Unlock()
		action := forwardPacket
		if rule != nil {
			action = rule(connection.index, head)
		}
		if action == stopReadingConnection {
			p.stopReading <- connection.index
			<-connection.closed
			return
		}
		packet, err := readPacketRest(connection.plugin, head, consumed)
		if err != nil {
			return
		}
		event := p.eventFor(connection.index, true, packet)
		event.swallowed = action == swallowPacket
		p.record(event)
		if action == swallowPacket {
			continue
		}
		if _, err := connection.broker.Write(packet.raw); err != nil {
			return
		}
	}
}

func (p *faultProxy) forwardFromBroker(connection *proxiedConnection) {
	defer connection.close()
	for {
		head, consumed, err := readPacketHead(connection.broker)
		if err != nil {
			return
		}
		packet, err := readPacketRest(connection.broker, head, consumed)
		if err != nil {
			return
		}
		event := p.eventFor(connection.index, false, packet)
		p.mu.Lock()
		rule := p.brokerRule
		p.mu.Unlock()
		var hold <-chan struct{}
		raw := packet.raw
		if rule != nil {
			var replacement []byte
			hold, replacement = rule(connection.index, packet)
			if replacement != nil {
				raw = replacement
				event.replaced = true
			}
		}
		event.held = hold != nil
		p.record(event)
		if hold == nil {
			p.writeToPlugin(connection, raw)
			continue
		}
		released := event
		released.held = false
		released.released = true
		go func() {
			select {
			case <-hold:
				p.writeToPlugin(connection, raw)
				p.record(released)
			case <-connection.closed:
			}
		}()
	}
}

func (p *faultProxy) writeToPlugin(connection *proxiedConnection, raw []byte) {
	connection.writeMu.Lock()
	defer connection.writeMu.Unlock()
	_, _ = connection.plugin.Write(raw)
}

func (p *faultProxy) setPluginRule(rule pluginPacketRule) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pluginRule = rule
}

func (p *faultProxy) setBrokerRule(rule brokerPacketRule) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.brokerRule = rule
}

func (p *faultProxy) refuseConnections(refuse bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refusing = refuse
}

func (p *faultProxy) dropConnections() {
	p.mu.Lock()
	connections := append([]*proxiedConnection(nil), p.connections...)
	p.mu.Unlock()
	for _, connection := range connections {
		connection.close()
	}
}

func (p *faultProxy) connectionCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.connections)
}

func (p *faultProxy) events() []proxyEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]proxyEvent(nil), p.recorded...)
}

// pluginPublishTopic returns the topic of the last PUBLISH with this packet ID
// that the plugin wrote on the connection.
func (p *faultProxy) pluginPublishTopic(connection int, packetID uint16) string {
	events := p.events()
	for index := len(events) - 1; index >= 0; index-- {
		event := events[index]
		if event.connection == connection && event.fromPlugin && event.packetType == mqttPacketPublish && event.packetID == packetID {
			return event.topic
		}
	}
	return ""
}

func (p *faultProxy) waitForEvent(description string, match func(proxyEvent) bool) proxyEvent {
	var found proxyEvent
	Eventually(func() bool {
		for _, event := range p.events() {
			if match(event) {
				found = event
				return true
			}
		}
		return false
	}, 30*time.Second, 10*time.Millisecond).Should(BeTrue(), description)
	return found
}

// pluginPublishes lists the PUBLISH packets the plugin wrote on a connection,
// in the order it wrote them.
func (p *faultProxy) pluginPublishes(connection int) []proxyEvent {
	var publishes []proxyEvent
	for _, event := range p.events() {
		if event.connection == connection && event.fromPlugin && event.packetType == mqttPacketPublish {
			publishes = append(publishes, event)
		}
	}
	return publishes
}

func (p *faultProxy) pluginPacketTypes(connection int) []byte {
	var types []byte
	for _, event := range p.events() {
		if event.connection == connection && event.fromPlugin {
			types = append(types, event.packetType)
		}
	}
	return types
}

// silentListener accepts TCP connections and never answers, so an MQTT client
// waits for its CONNACK until its connect timeout.
type silentListener struct {
	listener net.Listener
	mu       sync.Mutex
	accepted []net.Conn
}

func newSilentListener() *silentListener {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: the silent listener cannot listen")
	silent := &silentListener{listener: listener}
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			silent.mu.Lock()
			silent.accepted = append(silent.accepted, connection)
			silent.mu.Unlock()
		}
	}()
	DeferCleanup(func() {
		_ = listener.Close()
		silent.mu.Lock()
		defer silent.mu.Unlock()
		for _, connection := range silent.accepted {
			_ = connection.Close()
		}
	})
	return silent
}

func (s *silentListener) url() string {
	return "tcp://" + s.listener.Addr().String()
}

// --- Streams under test ----------------------------------------------------

type outputUnderTest struct {
	produce service.MessageHandlerFunc
	stream  *service.Stream
	logs    *logRecorder
	stopped chan struct{}
	// runError is written before stopped closes
	runError error
	stopping atomic.Bool
}

func startOutput(outputYAML string) *outputUnderTest {
	builder := service.NewStreamBuilder()
	logs := &logRecorder{}
	builder.SetLogger(newRecordingLogger(logs))
	produce, err := builder.AddProducerFunc()
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: adding the producer")
	Expect(builder.AddOutputYAML(outputYAML)).To(Succeed(), "could not set the test up: the output YAML is invalid")
	stream, err := builder.Build()
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: building the output stream")
	output := &outputUnderTest{produce: produce, stream: stream, logs: logs, stopped: make(chan struct{})}
	go func() {
		defer close(output.stopped)
		output.runError = stream.Run(context.Background())
	}()
	DeferCleanup(output.stop)
	DeferCleanup(logs.printOnFailure)
	return output
}

func (o *outputUnderTest) send(metadata map[string]string, payload string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	message := service.NewMessage([]byte(payload))
	for key, value := range metadata {
		message.MetaSet(key, value)
	}
	return o.produce(ctx, message)
}

func (o *outputUnderTest) sendInBackground(metadata map[string]string, payload string) <-chan error {
	result := make(chan error, 1)
	go func() {
		result <- o.send(metadata, payload)
	}()
	return result
}

func (o *outputUnderTest) stop() {
	select {
	case <-o.stopped:
		if !o.stopping.Load() {
			Fail(fmt.Sprintf("could not set the test up: the output stream ended before the test stopped it: %v", o.runError))
		}
	default:
	}
	o.stopping.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = o.stream.Stop(ctx)
	<-o.stopped
}

type inputUnderTest struct {
	stream  *service.Stream
	logs    *logRecorder
	metrics *http.ServeMux
	stopped chan struct{}
	// runError is written before stopped closes
	runError error
	stopping atomic.Bool

	mu       sync.Mutex
	received []*service.Message
	gate     chan struct{}
}

func startInput(inputYAML string) *inputUnderTest {
	builder := service.NewStreamBuilder()
	logs := &logRecorder{}
	builder.SetLogger(newRecordingLogger(logs))
	metrics := http.NewServeMux()
	builder.SetHTTPMux(metrics)
	Expect(builder.SetMetricsYAML("prometheus: {}")).To(Succeed(), "could not set the test up: the metrics YAML is invalid")
	Expect(builder.AddInputYAML(inputYAML)).To(Succeed(), "could not set the test up: the input YAML is invalid")
	input := &inputUnderTest{logs: logs, metrics: metrics, stopped: make(chan struct{})}
	Expect(builder.AddConsumerFunc(input.consume)).To(Succeed(), "could not set the test up: adding the consumer")
	stream, err := builder.Build()
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: building the input stream")
	input.stream = stream
	go func() {
		defer close(input.stopped)
		input.runError = stream.Run(context.Background())
	}()
	DeferCleanup(input.stop)
	DeferCleanup(logs.printOnFailure)
	return input
}

func (i *inputUnderTest) consume(ctx context.Context, message *service.Message) error {
	i.mu.Lock()
	i.received = append(i.received, message.Copy())
	gate := i.gate
	i.mu.Unlock()
	if gate == nil {
		return nil
	}
	select {
	case <-gate:
	case <-ctx.Done():
	}
	return nil
}

// blockConsumer makes the next consumed message wait, so the input's reads
// stop at the pipeline and later messages stay in the input's buffer.
func (i *inputUnderTest) blockConsumer() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.gate = make(chan struct{})
}

func (i *inputUnderTest) releaseConsumer() {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.gate != nil {
		close(i.gate)
		i.gate = nil
	}
}

func (i *inputUnderTest) messages() []*service.Message {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]*service.Message(nil), i.received...)
}

func (i *inputUnderTest) messagesWith(key string, value string) []*service.Message {
	var matching []*service.Message
	for _, message := range i.messages() {
		if found, exists := message.MetaGet(key); exists && found == value {
			matching = append(matching, message)
		}
	}
	return matching
}

func (i *inputUnderTest) waitForMessageWith(key string, value string) *service.Message {
	Eventually(func() int { return len(i.messagesWith(key, value)) }, 30*time.Second, 20*time.Millisecond).
		Should(BeNumerically(">=", 1), "input message with %s=%s", key, value)
	return i.messagesWith(key, value)[0]
}

func (i *inputUnderTest) waitForLog(substring string) {
	Eventually(i.logs.text, 30*time.Second, 20*time.Millisecond).Should(ContainSubstring(substring))
}

// pluginSourceContains reports whether a non-test Go file of the plugin
// contains text, so a check for an absent counter or log line fails when the
// plugin no longer produces that counter or line at all.
func pluginSourceContains(text string) bool {
	files, err := filepath.Glob("*.go")
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: listing the plugin source")
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		source, err := os.ReadFile(file)
		Expect(err).NotTo(HaveOccurred(), "could not set the test up: reading %s", file)
		if strings.Contains(string(source), text) {
			return true
		}
	}
	return false
}

// pluginLogText returns text after checking that the plugin source still
// contains it; pass the constant part of a formatted log line.
func pluginLogText(text string) string {
	Expect(pluginSourceContains(text)).To(BeTrue(), "could not set the test up: no plugin source file contains the log text %q", text)
	return text
}

// counter reads a counter of the input from the Prometheus endpoint. The
// endpoint lists a counter only after its first increment, so a counter that
// was never incremented reads as 0. The name is first checked against the
// plugin source, so a misspelled or removed counter fails the setup instead of
// reading as 0.
func (i *inputUnderTest) counter(name string) float64 {
	Expect(pluginSourceContains(`NewCounter("`+name+`")`)).To(BeTrue(),
		"could not set the test up: the input registers no counter %s, so it would always read as 0", name)
	recorder := httptest.NewRecorder()
	i.metrics.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, line := range strings.Split(recorder.Body.String(), "\n") {
		if !strings.HasPrefix(line, name+"{") && !strings.HasPrefix(line, name+" ") {
			continue
		}
		fields := strings.Fields(line)
		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		Expect(err).NotTo(HaveOccurred(), "could not set the test up: cannot parse the metrics line %q", line)
		return value
	}
	return 0
}

func (i *inputUnderTest) stop() {
	select {
	case <-i.stopped:
		if !i.stopping.Load() {
			Fail(fmt.Sprintf("could not set the test up: the input stream ended before the test stopped it: %v", i.runError))
		}
	default:
	}
	i.stopping.Store(true)
	i.releaseConsumer()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = i.stream.Stop(ctx)
	<-i.stopped
}

func yamlList(values ...string) string {
	quoted := make([]string, 0, len(values))
	for _, value := range values {
		quoted = append(quoted, strconv.Quote(value))
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

func bigString(size int) string {
	return strings.Repeat("B", size)
}

func describeEvents(events []proxyEvent) string {
	var lines []string
	for _, event := range events {
		direction := "broker->plugin"
		if event.fromPlugin {
			direction = "plugin->broker"
		}
		lines = append(lines, fmt.Sprintf("conn=%d %s type=%d topic=%q id=%d dup=%t swallowed=%t held=%t released=%t replaced=%t",
			event.connection, direction, event.packetType, event.topic, event.packetID, event.duplicate, event.swallowed,
			event.held, event.released, event.replaced))
	}
	return strings.Join(lines, "\n")
}
