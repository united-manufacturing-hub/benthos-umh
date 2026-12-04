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

// Tests that pin the sparkplug_b input's IN-BIRTH, IN-DATA, IN-SEQ, IN-DEATH and IN-VAL behavior.

package sparkplug_plugin_test

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
	"google.golang.org/protobuf/proto"

	sparkplugb "github.com/united-manufacturing-hub/benthos-umh/sparkplug_plugin/sparkplugb"
)

const (
	indataDatatypeInt8      uint32 = 1
	indataDatatypeInt16     uint32 = 2
	indataDatatypeInt32     uint32 = 3
	indataDatatypeInt64     uint32 = 4
	indataDatatypeUInt8     uint32 = 5
	indataDatatypeUInt16    uint32 = 6
	indataDatatypeUInt32    uint32 = 7
	indataDatatypeUInt64    uint32 = 8
	indataDatatypeFloat     uint32 = 9
	indataDatatypeDouble    uint32 = 10
	indataDatatypeBoolean   uint32 = 11
	indataDatatypeString    uint32 = 12
	indataDatatypeDateTime  uint32 = 13
	indataDatatypeText      uint32 = 14
	indataDatatypeUUID      uint32 = 15
	indataDatatypeDataSet   uint32 = 16
	indataDatatypeBytes     uint32 = 17
	indataDatatypeFile      uint32 = 18
	indataDatatypeTemplate  uint32 = 19
	indataDatatypeInt8Array uint32 = 22
	indataDatatypeStrArray  uint32 = 33
)

var indataAllRoles = []string{"secondary_passive", "secondary_active", "primary"}

func indataSendsRebirthRequests(role string) bool {
	return role != "secondary_passive"
}

// indataPayload encodes a payload; a nil seq or timestamp leaves the field out.
func indataPayload(seq *uint64, timestamp *uint64, metrics ...*sparkplugb.Payload_Metric) []byte {
	payload := &sparkplugb.Payload{Timestamp: timestamp, Seq: seq, Metrics: metrics}
	encoded, err := proto.Marshal(payload)
	Expect(err).NotTo(HaveOccurred())
	return encoded
}

func indataNow() *uint64 {
	return proto.Uint64(uint64(time.Now().UnixMilli()))
}

func indataTwosComplement32(value int32) uint32 {
	return uint32(value)
}

func indataTwosComplement64(value int64) uint64 {
	return uint64(value)
}

func indataBdSeqMetric(value uint64) *sparkplugb.Payload_Metric {
	return &sparkplugb.Payload_Metric{
		Name:     proto.String("bdSeq"),
		Datatype: proto.Uint32(indataDatatypeInt64),
		Value:    &sparkplugb.Payload_Metric_LongValue{LongValue: value},
	}
}

// indataNamedLong is a metric with a name and an Int64 value, without alias.
func indataNamedLong(name string, value uint64) *sparkplugb.Payload_Metric {
	return &sparkplugb.Payload_Metric{
		Name:     proto.String(name),
		Datatype: proto.Uint32(indataDatatypeInt64),
		Value:    &sparkplugb.Payload_Metric_LongValue{LongValue: value},
	}
}

// indataAliasOnlyLong is a DATA metric with only an alias and a long value.
func indataAliasOnlyLong(alias uint64, value uint64) *sparkplugb.Payload_Metric {
	return &sparkplugb.Payload_Metric{
		Alias: proto.Uint64(alias),
		Value: &sparkplugb.Payload_Metric_LongValue{LongValue: value},
	}
}

// indataValueText returns the JSON text of the "value" key of an emitted metric message.
func indataValueText(message *service.Message) string {
	body, err := message.AsBytes()
	Expect(err).NotTo(HaveOccurred())
	var fields map[string]json.RawMessage
	Expect(json.Unmarshal(body, &fields)).To(Succeed())
	value, present := fields["value"]
	Expect(present).To(BeTrue(), "value key in %s", body)
	return string(value)
}

func indataJSONKeys(message *service.Message) []string {
	body, err := message.AsBytes()
	Expect(err).NotTo(HaveOccurred())
	var fields map[string]json.RawMessage
	Expect(json.Unmarshal(body, &fields)).To(Succeed())
	var keys []string
	for key := range fields {
		keys = append(keys, key)
	}
	return keys
}

func indataMetadataKeys(message *service.Message) []string {
	var keys []string
	_ = message.MetaWalk(func(key, _ string) error {
		keys = append(keys, key)
		return nil
	})
	return keys
}

type indataDeathEvent struct {
	Event       string `json:"event"`
	DeviceKey   string `json:"device_key"`
	GroupID     string `json:"group_id"`
	EdgeNodeID  string `json:"edge_node_id"`
	DeviceID    string `json:"device_id"`
	TimestampMs int64  `json:"timestamp_ms"`
}

func indataDecodeDeathEvent(message *service.Message) (indataDeathEvent, []string) {
	body, err := message.AsBytes()
	Expect(err).NotTo(HaveOccurred())
	var event indataDeathEvent
	Expect(json.Unmarshal(body, &event)).To(Succeed())
	return event, indataJSONKeys(message)
}

// indataMessageWhere returns the emitted messages whose metadata has every given key and value.
func indataMessagesWhere(input *inputUnderTest, wanted map[string]string) []*service.Message {
	var matching []*service.Message
	for _, message := range input.messages() {
		if indataMetadataMatches(message, wanted) {
			matching = append(matching, message)
		}
	}
	return matching
}

func indataMetadataMatches(message *service.Message, wanted map[string]string) bool {
	for key, value := range wanted {
		found, exists := message.MetaGet(key)
		if !exists || found != value {
			return false
		}
	}
	return true
}

func indataWaitForMessageWhere(input *inputUnderTest, wanted map[string]string) *service.Message {
	Eventually(func() int { return len(indataMessagesWhere(input, wanted)) }, 30*time.Second, 20*time.Millisecond).
		Should(BeNumerically(">=", 1), "input message with %v", wanted)
	return indataMessagesWhere(input, wanted)[0]
}

func indataDeathEvents(input *inputUnderTest) []*service.Message {
	return input.messagesWith("event_type", "device_offline")
}

// indataRebirthRequestsUnder counts the rebirth requests the observer saw on any topic.
func indataRebirthRequestsUnder(watcher *observer) int {
	return countMatching(watcher.all(), func(message observedMessage) bool { return isRebirthRequest(message.Payload) })
}

// indataStartSubscribedInput starts an input and waits until it subscribed its group.
func indataStartSubscribedInput(settings inputSettings) *inputUnderTest {
	input := startInput(settings.yaml())
	Eventually(input.logs.text, 30*time.Second, 20*time.Millisecond).
		Should(ContainSubstring(settings.subscribedLog(settings.groupID)), "could not set the test up: the input did not subscribe its group")
	return input
}

// indataWaitForArrival waits for the input's MQTT handler log, so the message reached the input and not only the broker.
func indataWaitForArrival(input *inputUnderTest, topic string) {
	Eventually(input.logs.text, 30*time.Second, 20*time.Millisecond).
		Should(ContainSubstring("messageHandler: received message on topic "+topic+","),
			"could not set the test up: the input did not receive the message on %s", topic)
}

// indataHoldPipeline blocks the consumer at a filler and queues more fillers, because the pipeline reads two or three messages ahead.
func indataHoldPipeline(input *inputUnderTest, edge mqtt.Client, settings inputSettings) {
	input.blockConsumer()
	publishTo(edge, settings.nodeTopic("NBIRTH", "filler"), sparkplugPayload(0, indataNamedLong("filler", 0)))
	Eventually(func() int { return len(input.messagesWith("spb_edge_node_id", "filler")) }, 30*time.Second, 20*time.Millisecond).
		Should(BeNumerically(">=", 1), "could not set the test up: the blocked consumer received no filler message")
	for seq := uint64(1); seq <= 6; seq++ {
		publishTo(edge, settings.nodeTopic("NDATA", "filler"), sparkplugPayload(seq, indataNamedLong("filler", seq)))
	}
}

// indataCheckEventStampedAtProcessing holds a death message in the buffer and checks that its event time is after the release.
func indataCheckEventStampedAtProcessing(messageType string, deviceSuffix string, deathPayload []byte) {
	settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
	input := indataStartSubscribedInput(settings)
	edge := connectTestClient(uniqueName("edge"))
	deathTopic := settings.nodeTopic(messageType, "node1") + deviceSuffix

	indataHoldPipeline(input, edge, settings)
	publishTo(edge, deathTopic, deathPayload)
	indataWaitForArrival(input, deathTopic)
	Consistently(func() int { return len(indataDeathEvents(input)) }, 2*time.Second).
		Should(BeZero(), "could not set the test up: the event was emitted while the consumer was blocked, so the death message was not held in the buffer")
	releasedAt := time.Now()
	input.releaseConsumer()

	event, _ := indataDecodeDeathEvent(input.waitForMessageWith("event_type", "device_offline"))
	Expect(event.TimestampMs).To(BeNumerically(">=", releasedAt.UnixMilli()))
}

// --- IN-BIRTH ----------------------------------------------------------------

func indataCheckBirthEmitsAndCaches(role string) {
	settings := newInputSettings(role, "tcp://"+brokerAddress())
	watcher := newObserver(settings.nodeTopic("NCMD", "node1"))
	input := indataStartSubscribedInput(settings)
	edge := connectTestClient(uniqueName("edge"))

	nodeBirth := indataPayload(proto.Uint64(0), indataNow(),
		&sparkplugb.Payload_Metric{
			Name: proto.String("temperature"), Alias: proto.Uint64(1), Datatype: proto.Uint32(indataDatatypeInt32),
			Value: &sparkplugb.Payload_Metric_IntValue{IntValue: indataTwosComplement32(-5)},
		},
		&sparkplugb.Payload_Metric{
			Name: proto.String("broken"), Datatype: proto.Uint32(indataDatatypeDouble),
			Value: &sparkplugb.Payload_Metric_DoubleValue{DoubleValue: math.NaN()},
		},
		&sparkplugb.Payload_Metric{
			Name: proto.String("pressure"), Alias: proto.Uint64(2), Datatype: proto.Uint32(indataDatatypeInt16),
			Value: &sparkplugb.Payload_Metric_IntValue{IntValue: 3},
		},
	)
	publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), nodeBirth)
	// the DBIRTH seq jumps; a node state record that the DBIRTH did not update would see a gap at seq 11
	deviceBirth := indataPayload(proto.Uint64(10), indataNow(), &sparkplugb.Payload_Metric{
		Name: proto.String("speed"), Alias: proto.Uint64(1), Datatype: proto.Uint32(indataDatatypeInt64),
		Value: &sparkplugb.Payload_Metric_LongValue{LongValue: 4},
	})
	publishTo(edge, settings.nodeTopic("DBIRTH", "node1")+"/dev1", deviceBirth)
	publishTo(edge, settings.nodeTopic("NDATA", "node1"), indataPayload(proto.Uint64(11), indataNow(),
		&sparkplugb.Payload_Metric{Alias: proto.Uint64(1), Value: &sparkplugb.Payload_Metric_IntValue{IntValue: indataTwosComplement32(-7)}}))
	publishTo(edge, settings.nodeTopic("DDATA", "node1")+"/dev1", indataPayload(proto.Uint64(12), indataNow(),
		indataAliasOnlyLong(1, indataTwosComplement64(-9))))

	nodeData := indataWaitForMessageWhere(input, map[string]string{"spb_message_type": "NDATA", "spb_sequence": "11"})
	deviceData := indataWaitForMessageWhere(input, map[string]string{"spb_message_type": "DDATA", "spb_sequence": "12"})

	nodeBirthMessages := input.messagesWith("spb_message_type", "NBIRTH")
	Expect(nodeBirthMessages).To(HaveLen(2))
	Expect(metadataOf(nodeBirthMessages[0], "spb_metric_name")).To(Equal("temperature"))
	Expect(metadataOf(nodeBirthMessages[1], "spb_metric_name")).To(Equal("pressure"))
	Expect(metadataOf(nodeBirthMessages[0], "spb_metrics_in_payload")).To(Equal("3"))
	Expect(input.messagesWith("spb_metric_name", "broken")).To(BeEmpty())
	Expect(input.messagesWith("spb_message_type", "DBIRTH")).To(HaveLen(1))

	Expect(metadataOf(nodeData, "spb_metric_name")).To(Equal("temperature"))
	Expect(metadataOf(nodeData, "spb_datatype")).To(Equal("Int32"))
	Expect(indataValueText(nodeData)).To(Equal("-7"))
	Expect(metadataOf(deviceData, "spb_metric_name")).To(Equal("speed"))
	Expect(metadataOf(deviceData, "spb_datatype")).To(Equal("Int64"))
	Expect(indataValueText(deviceData)).To(Equal("-9"))

	Expect(input.logs.text()).NotTo(ContainSubstring(pluginLogText("Discovered new node")))
	Expect(input.logs.text()).NotTo(ContainSubstring(pluginLogText("Sequence gap detected")))
	if indataSendsRebirthRequests(role) {
		Consistently(func() int { return rebirthRequestsOn(watcher, settings.nodeTopic("NCMD", "node1")) }, 2*time.Second).Should(BeZero())
	}
}

// Sparkplug 2.2 p.15 §7.1.2, p.16 §7.3.1, p.47 §15.1.2; 3.0 payloads-alias-birth-requirement. Same as 2.2 and 3.0.
var _ = Describe("IN-BIRTH-01: births emit one message per metric, set the node state record and cache aliases with name and datatype per device key", Label(specificationLabel), func() {
	for _, role := range indataAllRoles {
		It("in the role "+role, func() {
			indataCheckBirthEmitsAndCaches(role)
		})
	}
})

// Sparkplug: not covered.
var _ = Describe("IN-BIRTH-02: a new birth adds and overwrites aliases, removes none, and an NBIRTH leaves the device caches unchanged", Label(specificationLabel), func() {
	It("resolves an alias the new birth no longer lists to its old name", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))
		nodeTopic := settings.nodeTopic("NBIRTH", "node1")
		deviceTopic := settings.nodeTopic("DBIRTH", "node1") + "/dev1"

		publishTo(edge, nodeTopic, sparkplugPayload(0, longMetric("first", 1, 1), longMetric("second", 2, 2)))
		publishTo(edge, deviceTopic, sparkplugPayload(1, longMetric("deviceMetric", 5, 5)))
		publishTo(edge, nodeTopic, sparkplugPayload(2, longMetric("replaced", 2, 2), longMetric("added", 3, 3), longMetric("nodeAliasFive", 5, 5)))
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(3,
			indataAliasOnlyLong(1, 10), indataAliasOnlyLong(2, 20), indataAliasOnlyLong(3, 30)))
		publishTo(edge, settings.nodeTopic("DDATA", "node1")+"/dev1", sparkplugPayload(4, indataAliasOnlyLong(5, 50)))
		publishTo(edge, deviceTopic, sparkplugPayload(5, longMetric("deviceAdded", 6, 6)))
		publishTo(edge, settings.nodeTopic("DDATA", "node1")+"/dev1", sparkplugPayload(6, indataAliasOnlyLong(5, 51), indataAliasOnlyLong(6, 61)))

		resolvedName := func(sequence string, alias string) string {
			message := indataWaitForMessageWhere(input, map[string]string{"spb_sequence": sequence, "spb_alias": alias})
			return metadataOf(message, "spb_metric_name")
		}
		Expect(resolvedName("3", "1")).To(Equal("first"))
		Expect(resolvedName("3", "2")).To(Equal("replaced"))
		Expect(resolvedName("3", "3")).To(Equal("added"))
		Expect(resolvedName("4", "5")).To(Equal("deviceMetric"))
		Expect(resolvedName("6", "5")).To(Equal("deviceMetric"))
		Expect(resolvedName("6", "6")).To(Equal("deviceAdded"))
	})
})

// Sparkplug: not covered.
var _ = Describe("IN-BIRTH-03: the stored bdSeq and spb_bdseq", Label(specificationLabel), func() {
	It("stores a birth's bdSeq only with an existing record, a payload timestamp and a value other than 0, and adds the stored value to every metric message", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))
		nodeTopic := settings.nodeTopic("NBIRTH", "node1")

		bdseqOf := func(metricName string) string {
			return metadataOf(input.waitForMessageWith("spb_metric_name", metricName), "spb_bdseq")
		}

		publishTo(edge, nodeTopic, indataPayload(proto.Uint64(0), indataNow(), indataBdSeqMetric(5), indataNamedLong("firstBirth", 1)))
		Expect(bdseqOf("firstBirth")).To(Equal("0"))

		publishTo(edge, nodeTopic, indataPayload(proto.Uint64(0), indataNow(), indataBdSeqMetric(6), indataNamedLong("secondBirth", 1)))
		Expect(bdseqOf("secondBirth")).To(Equal("6"))

		publishTo(edge, settings.nodeTopic("NDATA", "node1"), indataPayload(proto.Uint64(1), indataNow(), indataNamedLong("data", 1)))
		Expect(bdseqOf("data")).To(Equal("6"))

		publishTo(edge, nodeTopic, indataPayload(proto.Uint64(0), nil, indataBdSeqMetric(7), indataNamedLong("birthWithoutTimestamp", 1)))
		Expect(bdseqOf("birthWithoutTimestamp")).To(Equal("6"))

		publishTo(edge, nodeTopic, indataPayload(proto.Uint64(0), indataNow(), indataBdSeqMetric(0), indataNamedLong("birthWithBdSeqZero", 1)))
		Expect(bdseqOf("birthWithBdSeqZero")).To(Equal("6"))

		publishTo(edge, settings.nodeTopic("DBIRTH", "node1")+"/dev1", indataPayload(proto.Uint64(1), indataNow(), indataBdSeqMetric(8), indataNamedLong("deviceBirth", 1)))
		Expect(bdseqOf("deviceBirth")).To(Equal("8"))

		host := connectTestClient(uniqueName("host"))
		publishTo(host, settings.nodeTopic("NCMD", "node1"), indataPayload(nil, indataNow(), indataNamedLong("command", 1)))
		Expect(bdseqOf("command")).To(Equal("8"))

		// a DATA message is the first message of node2, so its NBIRTH finds a record
		publishTo(edge, settings.nodeTopic("NDATA", "node2"), indataPayload(proto.Uint64(1), indataNow(), indataNamedLong("node2Data", 1)))
		Expect(bdseqOf("node2Data")).To(Equal("0"))
		publishTo(edge, settings.nodeTopic("NBIRTH", "node2"), indataPayload(proto.Uint64(0), indataNow(), indataBdSeqMetric(4), indataNamedLong("node2Birth", 1)))
		Expect(bdseqOf("node2Birth")).To(Equal("4"))
	})
})

// --- IN-DATA -----------------------------------------------------------------

// Sparkplug 2.2 p.47 §15.1.2; 3.0 payloads-alias-data-cmd-requirement. Same as 2.2 and 3.0.
var _ = Describe("IN-DATA-01: DATA restores name and datatype from the alias cache of the same device key", Label(specificationLabel), func() {
	It("emits one message per metric with the cached name and datatype, and does not resolve from another device key", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))

		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), indataPayload(proto.Uint64(0), indataNow(), &sparkplugb.Payload_Metric{
			Name: proto.String("nodeTemperature"), Alias: proto.Uint64(1), Datatype: proto.Uint32(indataDatatypeInt16),
			Value: &sparkplugb.Payload_Metric_IntValue{IntValue: 1},
		}))
		publishTo(edge, settings.nodeTopic("DBIRTH", "node1")+"/dev1", indataPayload(proto.Uint64(1), indataNow(), &sparkplugb.Payload_Metric{
			Name: proto.String("deviceTemperature"), Alias: proto.Uint64(1), Datatype: proto.Uint32(indataDatatypeInt32),
			Value: &sparkplugb.Payload_Metric_IntValue{IntValue: 1},
		}))
		publishTo(edge, settings.nodeTopic("DDATA", "node1")+"/dev1", indataPayload(proto.Uint64(2), indataNow(),
			&sparkplugb.Payload_Metric{Alias: proto.Uint64(1), Value: &sparkplugb.Payload_Metric_IntValue{IntValue: indataTwosComplement32(-5)}},
			&sparkplugb.Payload_Metric{Alias: proto.Uint64(1), Value: &sparkplugb.Payload_Metric_IntValue{IntValue: indataTwosComplement32(-6)}},
			&sparkplugb.Payload_Metric{Name: proto.String("broken"), Datatype: proto.Uint32(indataDatatypeDouble), Value: &sparkplugb.Payload_Metric_DoubleValue{DoubleValue: math.Inf(1)}},
		))
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), indataPayload(proto.Uint64(3), indataNow(),
			&sparkplugb.Payload_Metric{Alias: proto.Uint64(1), Value: &sparkplugb.Payload_Metric_IntValue{IntValue: indataTwosComplement32(-300)}}))
		publishTo(edge, settings.nodeTopic("DDATA", "node1")+"/dev2", indataPayload(proto.Uint64(4), indataNow(),
			&sparkplugb.Payload_Metric{Alias: proto.Uint64(1), Value: &sparkplugb.Payload_Metric_IntValue{IntValue: 9}}))

		otherDevice := indataWaitForMessageWhere(input, map[string]string{"spb_sequence": "4"})
		Expect(metadataOf(otherDevice, "spb_metric_name")).To(Equal("alias_1"))
		_, hasDatatype := otherDevice.MetaGet("spb_datatype")
		Expect(hasDatatype).To(BeFalse())

		deviceData := input.messagesWith("spb_sequence", "2")
		Expect(deviceData).To(HaveLen(2))
		for index, expected := range []string{"-5", "-6"} {
			Expect(metadataOf(deviceData[index], "spb_metric_name")).To(Equal("deviceTemperature"))
			Expect(metadataOf(deviceData[index], "spb_datatype")).To(Equal("Int32"))
			Expect(metadataOf(deviceData[index], "spb_metrics_in_payload")).To(Equal("3"))
			Expect(indataValueText(deviceData[index])).To(Equal(expected))
		}

		nodeData := input.messagesWith("spb_sequence", "3")
		Expect(nodeData).To(HaveLen(1))
		Expect(metadataOf(nodeData[0], "spb_metric_name")).To(Equal("nodeTemperature"))
		Expect(metadataOf(nodeData[0], "spb_datatype")).To(Equal("Int16"))
		Expect(indataValueText(nodeData[0])).To(Equal("-300"))
	})
})

func indataCheckAliasZero(role string) {
	settings := newInputSettings(role, "tcp://"+brokerAddress())
	ncmdTopic := settings.nodeTopic("NCMD", "node1")
	watcher := newObserver(ncmdTopic)
	input := indataStartSubscribedInput(settings)
	edge := connectTestClient(uniqueName("edge"))

	publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, longMetric("zero", 0, 1), longMetric("one", 1, 1)))
	birthWithAliasZero := input.waitForMessageWith("spb_metric_name", "zero")
	Expect(metadataOf(birthWithAliasZero, "spb_alias")).To(Equal("0"))
	Expect(indataJSONKeys(birthWithAliasZero)).NotTo(ContainElement("alias"))

	publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(1, indataAliasOnlyLong(0, 2)))
	dataWithAliasZero := input.waitForMessageWith("spb_sequence", "1")
	Expect(metadataOf(dataWithAliasZero, "spb_metric_name")).To(Equal("alias_0"))
	Consistently(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 2*time.Second).Should(BeZero())

	if !indataSendsRebirthRequests(role) {
		return
	}
	// control: an unknown alias other than 0 triggers a rebirth request in this role
	publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(2, indataAliasOnlyLong(9, 2)))
	input.waitForMessageWith("spb_metric_name", "alias_9")
	Eventually(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 10*time.Second).Should(Equal(1))
	// control for the 0 that the test of IN-DATA-04 reads: this path increments alias_rebirths
	Expect(input.counter("alias_rebirths")).To(Equal(1.0))
}

// Sparkplug 2.2 p.47 §15.1.2; 3.0 payloads-alias-data-cmd-requirement. Differs from 2.2 and 3.0.
var _ = Describe("IN-DATA-02: alias 0 is never cached and never resolved", Label(specificationLabel), func() {
	for _, role := range indataAllRoles {
		It("in the role "+role+": emits DATA alias 0 as alias_0 without a rebirth request", func() {
			indataCheckAliasZero(role)
		})
	}
})

func indataCheckDiscoveryRebirth(role string, requestBirthOnConnect bool) {
	settings := newInputSettings(role, "tcp://"+brokerAddress())
	settings.topLevel = fmt.Sprintf("  request_birth_on_connect: %t\n", requestBirthOnConnect)
	ncmdTopic := settings.nodeTopic("NCMD", "fresh")
	watcher := newObserver(ncmdTopic)
	input := indataStartSubscribedInput(settings)
	edge := connectTestClient(uniqueName("edge"))

	publishTo(edge, settings.nodeTopic("NDATA", "fresh"), sparkplugPayload(5, longMetric("temperature", 7, 20)))
	emitted := input.waitForMessageWith("spb_edge_node_id", "fresh")
	Expect(metadataOf(emitted, "spb_metric_name")).To(Equal("temperature"))
	input.waitForLog(fmt.Sprintf("Discovered new node from NDATA message: %s/fresh", settings.groupID))

	if indataSendsRebirthRequests(role) && requestBirthOnConnect {
		Eventually(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 10*time.Second).Should(Equal(1))
		Expect(input.counter("discovery_rebirths")).To(Equal(1.0))
		return
	}
	Consistently(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 2*time.Second).Should(BeZero())
	Expect(input.counter("discovery_rebirths")).To(BeZero())
	Expect(input.counter("rebirths_suppressed")).To(Equal(1.0))
}

// Sparkplug 2.2 no rule; 3.0 no tck-id. Same as 2.2 and 3.0.
var _ = Describe("IN-DATA-04: DATA from a node without a node state record", Label(specificationLabel), func() {
	for _, role := range indataAllRoles {
		It("in the role "+role+" with request_birth_on_connect true (default) is emitted, and a rebirth request follows in the active roles", func() {
			indataCheckDiscoveryRebirth(role, true)
		})
	}
	for _, role := range []string{"secondary_active", "primary"} {
		It("in the role "+role+" with request_birth_on_connect false is emitted without a rebirth request", func() {
			indataCheckDiscoveryRebirth(role, false)
		})
	}

	It("sends one request when the discovery and an unknown alias fire on the same message: the shared throttle suppresses the second", func() {
		settings := newInputSettings("secondary_active", "tcp://"+brokerAddress())
		ncmdTopic := settings.nodeTopic("NCMD", "fresh")
		watcher := newObserver(ncmdTopic)
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))

		publishTo(edge, settings.nodeTopic("NDATA", "fresh"), sparkplugPayload(1, indataAliasOnlyLong(7, 20)))
		input.waitForMessageWith("spb_metric_name", "alias_7")
		Eventually(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 10*time.Second).Should(Equal(1))
		Consistently(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 2*time.Second).Should(Equal(1))
		Expect(input.counter("discovery_rebirths")).To(Equal(1.0))
		Expect(input.counter("alias_rebirths")).To(BeZero())
		Expect(input.counter("rebirths_suppressed")).To(Equal(1.0))
	})

	It("sends no request to a node whose edge node ID contains a space or starts with whitespace, and still emits its DATA", func() {
		settings := newInputSettings("secondary_active", "tcp://"+brokerAddress())
		watcher := newObserver("spBv1.0/" + settings.groupID + "/NCMD/#")
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))

		publishTo(edge, settings.nodeTopic("NDATA", "Line 1"), sparkplugPayload(1, longMetric("temperature", 7, 20)))
		publishTo(edge, settings.nodeTopic("NDATA", " leading"), sparkplugPayload(1, longMetric("temperature", 7, 20)))
		input.waitForMessageWith("spb_edge_node_id", "Line 1")
		input.waitForMessageWith("spb_edge_node_id", " leading")
		input.waitForLog("embedded whitespace in part 1")
		input.waitForLog("leading/trailing whitespace in part 1")
		Consistently(func() int { return indataRebirthRequestsUnder(watcher) }, 2*time.Second).Should(BeZero())
	})
})

// Sparkplug 2.2 p.47 §15.1.2, p.44 §14.2; 3.0 no tck-id. Differs from 2.2 and 3.0 (SHOULD).
var _ = Describe("IN-DATA-06: the is_transient flag is ignored", Label(specificationLabel), func() {
	It("emits a transient metric with the same keys as a plain metric and no transient metadata", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))

		transient := longMetric("transient", 1, 1)
		transient.IsTransient = proto.Bool(true)
		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, transient, longMetric("plain", 2, 2)))
		transientMessage := input.waitForMessageWith("spb_metric_name", "transient")
		plainMessage := input.waitForMessageWith("spb_metric_name", "plain")

		Expect(indataMetadataKeys(transientMessage)).To(ConsistOf(indataMetadataKeys(plainMessage)))
		Expect(indataJSONKeys(transientMessage)).To(ConsistOf(indataJSONKeys(plainMessage)))
		for _, key := range indataMetadataKeys(transientMessage) {
			Expect(strings.ToLower(key)).NotTo(ContainSubstring("transient"))
		}
	})
})

// Sparkplug: not covered.
var _ = Describe("IN-DATA-07: spb_timestamp", Label(specificationLabel), func() {
	It("carries the metric timestamp, else the payload timestamp, and is absent when neither is set", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))

		const payloadTimestamp uint64 = 1700000000000
		const metricTimestamp uint64 = 1600000000000
		withOwnTimestamp := indataNamedLong("withOwnTimestamp", 1)
		withOwnTimestamp.Timestamp = proto.Uint64(metricTimestamp)
		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), indataPayload(proto.Uint64(0), proto.Uint64(payloadTimestamp),
			withOwnTimestamp, indataNamedLong("withoutOwnTimestamp", 2)))

		withOwnTimestampInData := indataNamedLong("dataWithOwnTimestamp", 3)
		withOwnTimestampInData.Timestamp = proto.Uint64(metricTimestamp + 1)
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), indataPayload(proto.Uint64(1), nil,
			withOwnTimestampInData, indataNamedLong("dataWithoutAnyTimestamp", 4)))

		Expect(metadataOf(input.waitForMessageWith("spb_metric_name", "withOwnTimestamp"), "spb_timestamp")).To(Equal(fmt.Sprint(metricTimestamp)))
		Expect(metadataOf(input.waitForMessageWith("spb_metric_name", "withoutOwnTimestamp"), "spb_timestamp")).To(Equal(fmt.Sprint(payloadTimestamp)))
		Expect(metadataOf(input.waitForMessageWith("spb_metric_name", "dataWithOwnTimestamp"), "spb_timestamp")).To(Equal(fmt.Sprint(metricTimestamp + 1)))
		_, present := input.waitForMessageWith("spb_metric_name", "dataWithoutAnyTimestamp").MetaGet("spb_timestamp")
		Expect(present).To(BeFalse())
	})
})

// --- IN-SEQ ------------------------------------------------------------------

func indataCheckSequenceChecks(role string) {
	settings := newInputSettings(role, "tcp://"+brokerAddress())
	ncmdTopic := settings.nodeTopic("NCMD", "nodeA")
	watcher := newObserver(ncmdTopic)
	input := indataStartSubscribedInput(settings)
	edge := connectTestClient(uniqueName("edge"))
	deviceSuffix := "/dev1"

	publishTo(edge, settings.nodeTopic("NBIRTH", "nodeA"), indataPayload(proto.Uint64(7), indataNow(), indataNamedLong("birthSeq7", 1)))
	publishTo(edge, settings.nodeTopic("NBIRTH", "nodeB"), indataPayload(proto.Uint64(100), indataNow(), indataNamedLong("otherNode", 1)))
	publishTo(edge, settings.nodeTopic("NDATA", "nodeA"), indataPayload(proto.Uint64(8), indataNow(), indataNamedLong("dataSeq8", 1)))
	publishTo(edge, settings.nodeTopic("DBIRTH", "nodeA")+deviceSuffix, indataPayload(proto.Uint64(20), indataNow(), indataNamedLong("deviceBirthSeq20", 1)))
	publishTo(edge, settings.nodeTopic("DDATA", "nodeA")+deviceSuffix, indataPayload(proto.Uint64(21), indataNow(), indataNamedLong("deviceDataSeq21", 1)))
	publishTo(edge, settings.nodeTopic("NBIRTH", "nodeA"), indataPayload(nil, indataNow(), indataNamedLong("birthWithoutSeq", 1)))
	publishTo(edge, settings.nodeTopic("NDATA", "nodeA"), indataPayload(proto.Uint64(1), indataNow(), indataNamedLong("dataSeq1", 1)))
	input.waitForMessageWith("spb_metric_name", "dataSeq1")
	Expect(input.logs.text()).NotTo(ContainSubstring(pluginLogText("Sequence gap detected")))

	publishTo(edge, settings.nodeTopic("NDATA", "nodeA"), indataPayload(nil, indataNow(), indataNamedLong("dataWithoutSeq", 1)))
	input.waitForMessageWith("spb_metric_name", "dataWithoutSeq")
	input.waitForLog(fmt.Sprintf("Sequence gap detected for device %s/nodeA: expected 2, got 0", settings.groupID))
	Expect(input.logs.count("Sequence gap detected")).To(Equal(1))

	if indataSendsRebirthRequests(role) {
		Eventually(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 10*time.Second).Should(Equal(1))
		return
	}
	Consistently(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 2*time.Second).Should(BeZero())
}

// Sparkplug 2.2 p.46 §15.1.1; 3.0 no tck-id. Differs from 3.0 only.
var _ = Describe("IN-SEQ-01: seq is checked only on NDATA and DDATA, against the same edge node; births set the reference; a missing seq counts as 0", Label(specificationLabel), func() {
	for _, role := range indataAllRoles {
		It("in the role "+role, func() {
			indataCheckSequenceChecks(role)
		})
	}
})

func indataCheckDeviceDeathSequence(role string) {
	settings := newInputSettings(role, "tcp://"+brokerAddress())
	ncmdTopic := settings.nodeTopic("NCMD", "node1")
	watcher := newObserver(ncmdTopic)
	input := indataStartSubscribedInput(settings)
	edge := connectTestClient(uniqueName("edge"))
	deviceSuffix := "/dev1"

	publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, indataNamedLong("nodeMetric", 1)))
	publishTo(edge, settings.nodeTopic("DBIRTH", "node1")+deviceSuffix, sparkplugPayload(1, indataNamedLong("deviceMetric", 1)))
	publishTo(edge, settings.nodeTopic("DDATA", "node1")+deviceSuffix, sparkplugPayload(2, indataNamedLong("deviceMetric", 2)))
	publishTo(edge, settings.nodeTopic("DDEATH", "node1")+deviceSuffix, sparkplugPayload(3))
	input.waitForMessageWith("spb_message_type", "DDEATH")
	Expect(input.logs.text()).NotTo(ContainSubstring(pluginLogText("Sequence gap detected")))
	Consistently(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, time.Second).Should(BeZero())

	publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(4, indataNamedLong("nodeMetric", 4)))
	input.waitForMessageWith("spb_sequence", "4")
	input.waitForLog(fmt.Sprintf("Sequence gap detected for device %s/node1: expected 3, got 4", settings.groupID))

	if indataSendsRebirthRequests(role) {
		Eventually(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 10*time.Second).Should(Equal(1))
		return
	}
	Consistently(func() int { return rebirthRequestsOn(watcher, ncmdTopic) }, 2*time.Second).Should(BeZero())
}

// Sparkplug 2.2 p.60 §16.7, p.67 §17.8; 3.0 topics-ddeath-seq-num, payloads-ddeath-seq-number. Differs from 3.0 only.
var _ = Describe("IN-SEQ-03: a DDEATH does not update the node's last seq", Label(specificationLabel), func() {
	for _, role := range indataAllRoles {
		It("in the role "+role+": the NDATA after a DDEATH with the next seq counts as a gap", func() {
			indataCheckDeviceDeathSequence(role)
		})
	}
})

// --- IN-DEATH ----------------------------------------------------------------

// Sparkplug 2.2 p.15 §7.1.1, p.23 §8.2; 3.0 operational-behavior-edge-node-termination-host-action-ndeath-node-offline. Same as 2.2 and 3.0.
var _ = Describe("IN-DEATH-01: every decodable NDEATH emits one DeviceOffline event for the node", Label(specificationLabel), func() {
	It("emits the event for a node it has never seen, once per NDEATH, with the processing time, and none for an undecodable payload", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))
		hourAgo := proto.Uint64(uint64(time.Now().Add(-time.Hour).UnixMilli()))

		publishedAt := time.Now()
		publishTo(edge, settings.nodeTopic("NDEATH", "ghost"), indataPayload(nil, hourAgo, indataBdSeqMetric(3)))
		first := input.waitForMessageWith("event_type", "device_offline")
		receivedAt := time.Now()

		event, keys := indataDecodeDeathEvent(first)
		Expect(event.Event).To(Equal("DeviceOffline"))
		Expect(event.DeviceKey).To(Equal(settings.groupID + "/ghost"))
		Expect(event.GroupID).To(Equal(settings.groupID))
		Expect(event.EdgeNodeID).To(Equal("ghost"))
		Expect(keys).NotTo(ContainElement("device_id"))
		Expect(event.TimestampMs).To(BeNumerically(">=", publishedAt.UnixMilli()))
		Expect(event.TimestampMs).To(BeNumerically("<=", receivedAt.UnixMilli()))
		Expect(metadataOf(first, "spb_message_type")).To(Equal("NDEATH"))
		Expect(metadataOf(first, "spb_device_key")).To(Equal(settings.groupID + "/ghost"))

		publishTo(edge, settings.nodeTopic("NDEATH", "ghost"), indataPayload(nil, hourAgo, indataBdSeqMetric(3)))
		Eventually(func() int { return len(indataDeathEvents(input)) }, 10*time.Second).Should(Equal(2))

		publishTo(edge, settings.nodeTopic("NDEATH", "garbled"), []byte{0xff})
		input.waitForLog("Failed to unmarshal Sparkplug payload from topic " + settings.nodeTopic("NDEATH", "garbled"))
		Consistently(func() int { return len(indataDeathEvents(input)) }, 2*time.Second).Should(Equal(2))
		Expect(input.counter("messages_errored")).To(Equal(1.0))
	})

	It("stamps the event with the time the input takes the NDEATH from its buffer, not the arrival time", func() {
		indataCheckEventStampedAtProcessing("NDEATH", "", sparkplugPayload(0, indataBdSeqMetric(0)))
	})
})

// Sparkplug 2.2 no rule; 3.0 operational-behavior-edge-node-termination-host-action-ndeath-devices-offline. Differs from 3.0 only.
var _ = Describe("IN-DEATH-02: an NDEATH emits no offline event for the node's devices", Label(specificationLabel), func() {
	It("emits one event for the node and none for its two born devices", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))

		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, indataBdSeqMetric(0), indataNamedLong("nodeMetric", 1)))
		publishTo(edge, settings.nodeTopic("DBIRTH", "node1")+"/dev1", sparkplugPayload(1, indataNamedLong("deviceMetric", 1)))
		publishTo(edge, settings.nodeTopic("DBIRTH", "node1")+"/dev2", sparkplugPayload(2, indataNamedLong("deviceMetric", 1)))
		Eventually(func() int { return len(input.messagesWith("spb_message_type", "DBIRTH")) }, 30*time.Second, 20*time.Millisecond).
			Should(Equal(2), "the DBIRTH of both devices")
		messagesBeforeDeath := len(input.messages())
		publishTo(edge, settings.nodeTopic("NDEATH", "node1"), indataPayload(nil, indataNow(), indataBdSeqMetric(0)))

		nodeEvent := input.waitForMessageWith("event_type", "device_offline")
		Expect(metadataOf(nodeEvent, "spb_device_key")).To(Equal(settings.groupID + "/node1"))
		// any message for a device after the NDEATH, whatever its event_type, would raise the count
		Consistently(func() int { return len(input.messages()) }, 2*time.Second).Should(Equal(messagesBeforeDeath + 1))
	})
})

// Sparkplug 2.2 p.58 §16.1, p.67 §17.7; 3.0 no tck-id. Differs from 3.0 only.
var _ = Describe("IN-DEATH-03: an NDEATH whose bdSeq does not match the session still emits the event", Label(specificationLabel), func() {
	It("emits the event for a late Will, for the matching NDEATH and for a duplicate, and logs the mismatch warning", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))
		deathTopic := settings.nodeTopic("NDEATH", "node1")

		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, indataBdSeqMetric(1), indataNamedLong("firstSession", 1)))
		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, indataBdSeqMetric(3), indataNamedLong("currentSession", 1)))
		Expect(metadataOf(input.waitForMessageWith("spb_metric_name", "currentSession"), "spb_bdseq")).To(Equal("3"))

		publishTo(edge, deathTopic, indataPayload(nil, indataNow(), indataBdSeqMetric(2)))
		input.waitForLog(fmt.Sprintf("Ignoring stale NDEATH for node %s/node1: bdSeq mismatch (payload=2, stored=3)", settings.groupID))
		Eventually(func() int { return len(indataDeathEvents(input)) }, 10*time.Second).Should(Equal(1))

		publishTo(edge, deathTopic, indataPayload(nil, indataNow(), indataBdSeqMetric(3)))
		publishTo(edge, deathTopic, indataPayload(nil, indataNow(), indataBdSeqMetric(3)))
		Eventually(func() int { return len(indataDeathEvents(input)) }, 10*time.Second).Should(Equal(3))
		Expect(input.logs.count("Ignoring stale NDEATH")).To(Equal(1))

		// the first NBIRTH of node2 stores no bdSeq, so the matching NDEATH is logged as stale
		publishTo(edge, settings.nodeTopic("NBIRTH", "node2"), sparkplugPayload(0, indataBdSeqMetric(5), indataNamedLong("node2Session", 1)))
		publishTo(edge, settings.nodeTopic("NDEATH", "node2"), indataPayload(nil, indataNow(), indataBdSeqMetric(5)))
		input.waitForLog(fmt.Sprintf("Ignoring stale NDEATH for node %s/node2: bdSeq mismatch (payload=5, stored=0)", settings.groupID))
		Eventually(func() int {
			return len(indataMessagesWhere(input, map[string]string{"event_type": "device_offline", "spb_edge_node_id": "node2"}))
		}, 10*time.Second).
			Should(Equal(1))
	})
})

// Sparkplug 2.2 p.15 §7.1.1, p.16 §7.3.2, p.23 §8.2, p.25 §8.3; 3.0 operational-behavior-edge-node-termination-host-action-ndeath-node-tags-stale, operational-behavior-edge-node-termination-host-action-ndeath-devices-tags-stale, operational-behavior-edge-node-termination-host-action-ddeath-devices-tags-stale. Differs from 2.2 and 3.0 (SHOULD in 2.2).
var _ = Describe("IN-DEATH-04: no metric is marked stale after NDEATH or DDEATH", Label(specificationLabel), func() {
	It("emits only the DeviceOffline events and no message per metric", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))

		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, indataNamedLong("nodeFirst", 1), indataNamedLong("nodeSecond", 2)))
		publishTo(edge, settings.nodeTopic("DBIRTH", "node1")+"/dev1", sparkplugPayload(1, indataNamedLong("deviceFirst", 1), indataNamedLong("deviceSecond", 2)))
		input.waitForMessageWith("spb_metric_name", "deviceSecond")
		Expect(input.messages()).To(HaveLen(4))

		publishTo(edge, settings.nodeTopic("DDEATH", "node1")+"/dev1", sparkplugPayload(2, indataNamedLong("deviceFirst", 1)))
		publishTo(edge, settings.nodeTopic("NDEATH", "node1"), indataPayload(nil, indataNow(), indataBdSeqMetric(0)))
		Eventually(func() int { return len(indataDeathEvents(input)) }, 10*time.Second).Should(Equal(2))
		Consistently(func() int { return len(input.messages()) }, 2*time.Second).Should(Equal(6))

		for _, event := range indataDeathEvents(input) {
			_, hasMetricName := event.MetaGet("spb_metric_name")
			Expect(hasMetricName).To(BeFalse())
			_, keys := indataDecodeDeathEvent(event)
			for _, key := range keys {
				Expect(strings.ToLower(key)).NotTo(ContainSubstring("stale"))
			}
		}
	})
})

// Sparkplug 2.2 p.16 §7.3.2; 3.0 operational-behavior-edge-node-termination-host-action-ddeath-devices-offline. Differs from 3.0 only.
var _ = Describe("IN-DEATH-05: every decodable DDEATH emits one DeviceOffline event for the device", Label(specificationLabel), func() {
	It("emits the event for an unknown device, once per DDEATH, with the processing time, and none for an undecodable payload", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))
		deathTopic := settings.nodeTopic("DDEATH", "node1") + "/dev1"
		hourAgo := proto.Uint64(uint64(time.Now().Add(-time.Hour).UnixMilli()))

		publishedAt := time.Now()
		publishTo(edge, deathTopic, indataPayload(proto.Uint64(3), hourAgo))
		first := input.waitForMessageWith("event_type", "device_offline")
		receivedAt := time.Now()

		event, _ := indataDecodeDeathEvent(first)
		Expect(event.Event).To(Equal("DeviceOffline"))
		Expect(event.DeviceKey).To(Equal(settings.groupID + "/node1/dev1"))
		Expect(event.EdgeNodeID).To(Equal("node1"))
		Expect(event.DeviceID).To(Equal("dev1"))
		Expect(event.TimestampMs).To(BeNumerically(">=", publishedAt.UnixMilli()))
		Expect(event.TimestampMs).To(BeNumerically("<=", receivedAt.UnixMilli()))
		Expect(metadataOf(first, "spb_message_type")).To(Equal("DDEATH"))
		Expect(metadataOf(first, "spb_device_id")).To(Equal("dev1"))

		publishTo(edge, deathTopic, indataPayload(proto.Uint64(4), hourAgo))
		Eventually(func() int { return len(indataDeathEvents(input)) }, 10*time.Second).Should(Equal(2))

		publishTo(edge, settings.nodeTopic("DDEATH", "node1")+"/garbled", []byte{0xff})
		input.waitForLog("Failed to unmarshal Sparkplug payload from topic " + settings.nodeTopic("DDEATH", "node1") + "/garbled")
		Consistently(func() int { return len(indataDeathEvents(input)) }, 2*time.Second).Should(Equal(2))
	})

	It("stamps the event with the time the input takes the DDEATH from its buffer, not the arrival time", func() {
		indataCheckEventStampedAtProcessing("DDEATH", "/dev1", sparkplugPayload(1))
	})
})

// --- IN-VAL ------------------------------------------------------------------

type indataValueCase struct {
	metric        *sparkplugb.Payload_Metric
	expectedValue string
}

func indataTypedMetric(name string, datatype uint32, value any) *sparkplugb.Payload_Metric {
	metric := &sparkplugb.Payload_Metric{Name: proto.String(name), Datatype: proto.Uint32(datatype)}
	switch typed := value.(type) {
	case uint32:
		metric.Value = &sparkplugb.Payload_Metric_IntValue{IntValue: typed}
	case uint64:
		metric.Value = &sparkplugb.Payload_Metric_LongValue{LongValue: typed}
	case float32:
		metric.Value = &sparkplugb.Payload_Metric_FloatValue{FloatValue: typed}
	case float64:
		metric.Value = &sparkplugb.Payload_Metric_DoubleValue{DoubleValue: typed}
	case bool:
		metric.Value = &sparkplugb.Payload_Metric_BooleanValue{BooleanValue: typed}
	case string:
		metric.Value = &sparkplugb.Payload_Metric_StringValue{StringValue: typed}
	case []byte:
		metric.Value = &sparkplugb.Payload_Metric_BytesValue{BytesValue: typed}
	default:
		Fail(fmt.Sprintf("unsupported test value %T", value))
	}
	return metric
}

// Sparkplug: not covered.
var _ = Describe("IN-VAL-01: value conversion", Label(specificationLabel), func() {
	It("drops NaN and infinite Float and Double values with a log line and counts them in no metric", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))

		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0,
			indataTypedMetric("floatNaN", indataDatatypeFloat, float32(math.NaN())),
			indataTypedMetric("doublePositiveInfinity", indataDatatypeDouble, math.Inf(1)),
			indataTypedMetric("doubleNegativeInfinity", indataDatatypeDouble, math.Inf(-1)),
			indataNamedLong("witness", 1),
		))
		input.waitForMessageWith("spb_metric_name", "witness")
		Expect(input.messages()).To(HaveLen(1))
		Expect(input.logs.count("Failed to marshal metric value")).To(Equal(3))
		Expect(input.counter("messages_errored")).To(BeZero())
		Expect(input.counter("unsupported_value_drops")).To(BeZero())
		Expect(input.counter("messages_dropped")).To(BeZero())

		// control: a counter appears on /metrics only after its first increment, so a DataSet metric shows that this input counts the drops
		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(1, &sparkplugb.Payload_Metric{
			Name: proto.String("dataSetControl"), Datatype: proto.Uint32(indataDatatypeDataSet),
			Value: &sparkplugb.Payload_Metric_DatasetValue{DatasetValue: &sparkplugb.Payload_DataSet{NumOfColumns: proto.Uint64(0)}},
		}))
		input.waitForMessageWith("spb_metric_name", "dataSetControl")
		Expect(input.counter("unsupported_value_drops")).To(Equal(1.0))
	})

	It("emits each datatype as the requirement states", func() {
		settings := newInputSettings("secondary_passive", "tcp://"+brokerAddress())
		input := indataStartSubscribedInput(settings)
		edge := connectTestClient(uniqueName("edge"))

		birthCases := map[string]indataValueCase{
			"int8":       {indataTypedMetric("int8", indataDatatypeInt8, indataTwosComplement32(-5)), "-5"},
			"int16":      {indataTypedMetric("int16", indataDatatypeInt16, indataTwosComplement32(-300)), "-300"},
			"int32":      {indataTypedMetric("int32", indataDatatypeInt32, indataTwosComplement32(-70000)), "-70000"},
			"int64":      {indataTypedMetric("int64", indataDatatypeInt64, indataTwosComplement64(-50000000000)), "-50000000000"},
			"uint8":      {indataTypedMetric("uint8", indataDatatypeUInt8, uint32(200)), "200"},
			"uint16":     {indataTypedMetric("uint16", indataDatatypeUInt16, uint32(60000)), "60000"},
			"uint32":     {indataTypedMetric("uint32", indataDatatypeUInt32, uint32(4000000000)), "4000000000"},
			"uint64":     {indataTypedMetric("uint64", indataDatatypeUInt64, uint64(math.MaxUint64)), "18446744073709551615"},
			"float":      {indataTypedMetric("float", indataDatatypeFloat, float32(1.5)), "1.5"},
			"double":     {indataTypedMetric("double", indataDatatypeDouble, 2.25), "2.25"},
			"boolean":    {indataTypedMetric("boolean", indataDatatypeBoolean, true), "true"},
			"string":     {indataTypedMetric("string", indataDatatypeString, "text value"), `"text value"`},
			"text":       {indataTypedMetric("text", indataDatatypeText, "long text"), `"long text"`},
			"uuid":       {indataTypedMetric("uuid", indataDatatypeUUID, "0b1c2d3e-0000-4000-8000-000000000001"), `"0b1c2d3e-0000-4000-8000-000000000001"`},
			"datetime":   {indataTypedMetric("datetime", indataDatatypeDateTime, uint64(1700000000000)), "1700000000000"},
			"bytes":      {indataTypedMetric("bytes", indataDatatypeBytes, []byte{1, 2, 3}), `"AQID"`},
			"file":       {indataTypedMetric("file", indataDatatypeFile, []byte("file")), `"ZmlsZQ=="`},
			"int8Array":  {indataTypedMetric("int8Array", indataDatatypeInt8Array, []byte{0xff, 0x01}), `"/wE="`},
			"textArray":  {indataTypedMetric("textArray", indataDatatypeStrArray, []byte("a\x00b\x00")), `"YQBiAA=="`},
			"isNull":     {&sparkplugb.Payload_Metric{Name: proto.String("isNull"), Datatype: proto.Uint32(indataDatatypeInt32), IsNull: proto.Bool(true)}, "null"},
			"dataSet":    {&sparkplugb.Payload_Metric{Name: proto.String("dataSet"), Datatype: proto.Uint32(indataDatatypeDataSet), Value: &sparkplugb.Payload_Metric_DatasetValue{DatasetValue: &sparkplugb.Payload_DataSet{NumOfColumns: proto.Uint64(0)}}}, "null"},
			"template":   {&sparkplugb.Payload_Metric{Name: proto.String("template"), Datatype: proto.Uint32(indataDatatypeTemplate), Value: &sparkplugb.Payload_Metric_TemplateValue{TemplateValue: &sparkplugb.Payload_Template{}}}, "null"},
			"extension":  {&sparkplugb.Payload_Metric{Name: proto.String("extension"), Value: &sparkplugb.Payload_Metric_ExtensionValue{ExtensionValue: &sparkplugb.Payload_MetricValueExtension{}}}, "null"},
			"aliasInt32": {&sparkplugb.Payload_Metric{Name: proto.String("aliasInt32"), Alias: proto.Uint64(4), Datatype: proto.Uint32(indataDatatypeInt32), Value: &sparkplugb.Payload_Metric_IntValue{IntValue: 1}}, "1"},
		}
		var birthMetrics []*sparkplugb.Payload_Metric
		for _, valueCase := range birthCases {
			birthMetrics = append(birthMetrics, valueCase.metric)
		}
		birthMetrics = append(birthMetrics, &sparkplugb.Payload_Metric{Name: proto.String("withoutValue"), Datatype: proto.Uint32(indataDatatypeInt32)})
		publishTo(edge, settings.nodeTopic("NBIRTH", "node1"), sparkplugPayload(0, birthMetrics...))

		for name, valueCase := range birthCases {
			message := input.waitForMessageWith("spb_metric_name", name)
			Expect(indataValueText(message)).To(Equal(valueCase.expectedValue), name)
		}
		for _, name := range []string{"dataSet", "template", "extension"} {
			Expect(metadataOf(input.waitForMessageWith("spb_metric_name", name), "umh_conversion_status")).To(Equal("failed_unsupported_type"), name)
		}
		withoutValue := input.waitForMessageWith("spb_metric_name", "withoutValue")
		Expect(indataJSONKeys(withoutValue)).NotTo(ContainElement("value"))

		publishTo(edge, settings.nodeTopic("NDATA", "node1"), sparkplugPayload(1,
			&sparkplugb.Payload_Metric{Alias: proto.Uint64(4), Value: &sparkplugb.Payload_Metric_IntValue{IntValue: indataTwosComplement32(-5)}},
			&sparkplugb.Payload_Metric{Name: proto.String("namedWithoutDatatype"), Value: &sparkplugb.Payload_Metric_IntValue{IntValue: indataTwosComplement32(-5)}},
			&sparkplugb.Payload_Metric{Name: proto.String("namedWithDatatype"), Datatype: proto.Uint32(indataDatatypeInt32), Value: &sparkplugb.Payload_Metric_IntValue{IntValue: indataTwosComplement32(-5)}},
		))
		dataMessages := indataWaitForMessageWhere(input, map[string]string{"spb_sequence": "1", "spb_metric_name": "namedWithDatatype"})
		Expect(indataValueText(dataMessages)).To(Equal("-5"))
		Expect(indataValueText(indataWaitForMessageWhere(input, map[string]string{"spb_sequence": "1", "spb_metric_name": "aliasInt32"}))).To(Equal("-5"))
		Expect(indataValueText(input.waitForMessageWith("spb_metric_name", "namedWithoutDatatype"))).To(Equal("4294967291"))
	})
})
