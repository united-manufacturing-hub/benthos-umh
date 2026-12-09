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

// Tests that pin the sparkplug_b output's births, DATA, aliases, identifiers, values and UMH mapping.

package sparkplug_plugin_test

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	sparkplugb "github.com/united-manufacturing-hub/benthos-umh/sparkplug_plugin/sparkplugb"
)

const (
	outdataLocation = "plant.line1"
	outdataDevice   = "plant:line1"
)

// Sparkplug datatype numbers (Sparkplug 3.0 chapter "Payloads", section "Datatypes")
const (
	outdataInt8    uint32 = 1
	outdataInt16   uint32 = 2
	outdataInt32   uint32 = 3
	outdataInt64   uint32 = 4
	outdataUInt8   uint32 = 5
	outdataUInt32  uint32 = 7
	outdataUInt64  uint32 = 8
	outdataFloat   uint32 = 9
	outdataDouble  uint32 = 10
	outdataBoolean uint32 = 11
	outdataString  uint32 = 12
)

type outdataMetricConfig struct {
	name      string
	alias     int64
	typeName  string
	valueFrom string
}

func outdataMetricsYAML(metrics ...outdataMetricConfig) string {
	var builder strings.Builder
	builder.WriteString("  metrics:\n")
	for _, metric := range metrics {
		fmt.Fprintf(&builder, "    - name: %q\n      alias: %d\n      type: %q\n      value_from: %q\n",
			metric.name, metric.alias, metric.typeName, metric.valueFrom)
	}
	return builder.String()
}

func outdataGroupObserver(settings outputSettings) *observer {
	return newObserver("spBv1.0/" + settings.groupID + "/#")
}

func outdataPayloadAt(watcher *observer, topic string, index int) *sparkplugb.Payload {
	return decodeSparkplug(watcher.waitForTopic(topic, index+1)[index].Payload)
}

// outdataSendStructured sends a Go value as the content, as a Bloblang mapping produces it, instead of JSON bytes.
func outdataSendStructured(output *outputUnderTest, metadata map[string]string, structured any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	message := service.NewMessage(nil)
	message.SetStructured(structured)
	for key, value := range metadata {
		message.MetaSet(key, value)
	}
	return output.produce(ctx, message)
}

func outdataSendWithMutableMetadata(output *outputUnderTest, metadata map[string]any, payload string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	message := service.NewMessage([]byte(payload))
	for key, value := range metadata {
		message.MetaSetMut(key, value)
	}
	return output.produce(ctx, message)
}

// outdataWaitForNCMDSubscription waits for the NCMD subscription of the given number of connects; an earlier rebirth request is lost.
func outdataWaitForNCMDSubscription(output *outputUnderTest, connects int) {
	Eventually(func() int { return output.logs.count("Successfully subscribed to node rebirth commands") }, 30*time.Second, 20*time.Millisecond).
		Should(BeNumerically(">=", connects))
}

func outdataRequestRebirth(settings outputSettings) {
	host := connectTestClient(uniqueName("host"))
	publishTo(host, settings.topic("NCMD"), rebirthRequestPayload())
}

func outdataMetricWithAlias(payload *sparkplugb.Payload, alias uint64) *sparkplugb.Payload_Metric {
	for _, metric := range payload.Metrics {
		if metric.Alias != nil && metric.GetAlias() == alias {
			return metric
		}
	}
	return nil
}

func outdataAliasesByName(payload *sparkplugb.Payload) map[string]uint64 {
	aliases := make(map[string]uint64)
	for _, metric := range payload.Metrics {
		aliases[metric.GetName()] = metric.GetAlias()
	}
	return aliases
}

func outdataHasNoValue(metric *sparkplugb.Payload_Metric) bool {
	return metric.GetValue() == nil && !metric.GetIsNull()
}

func outdataExpectBetween(value uint64, earliest int64, latest int64, description string) {
	Expect(value).To(BeNumerically(">=", earliest), description)
	Expect(value).To(BeNumerically("<=", latest), description)
}

func outdataAwaitNewConnection(proxy *faultProxy, connectionsBefore int) {
	Eventually(proxy.connectionCount, 30*time.Second).Should(BeNumerically(">", connectionsBefore),
		"could not set the test up: the output opened no new connection through the proxy after the drop")
}

// outdataAwaitPrecondition waits for the scenario's messages before the verdict, so a timeout reads as a decline.
func outdataAwaitPrecondition(watcher *observer, topic string, count int, reason string) {
	Eventually(func() int { return len(watcher.onTopic(topic)) }, 30*time.Second, 20*time.Millisecond).
		Should(BeNumerically(">=", count), "could not set the test up: %s", reason)
}

// --- QoS and retain bits on the wire ---------------------------------------

type outdataPublishFlags struct {
	qos    byte
	retain bool
}

type outdataFlagRecorder struct {
	mu      sync.Mutex
	byTopic map[string][]outdataPublishFlags
}

func newOutdataFlagRecorder() *outdataFlagRecorder {
	return &outdataFlagRecorder{byTopic: make(map[string][]outdataPublishFlags)}
}

// rule reads QoS and retain from the PUBLISH fixed header, MQTT 3.1.1 §3.3.1 https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html#_Toc398718038
func (r *outdataFlagRecorder) rule(_ int, head packetHead) pluginAction {
	if head.packetType != mqttPacketPublish {
		return forwardPacket
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byTopic[head.topic] = append(r.byTopic[head.topic], outdataPublishFlags{
		qos:    (head.flags >> 1) & 0x03,
		retain: head.flags&0x01 != 0,
	})
	return forwardPacket
}

func (r *outdataFlagRecorder) flags(topic string) []outdataPublishFlags {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]outdataPublishFlags(nil), r.byTopic[topic]...)
}

// outdataRunWithQoS runs an output with mqtt.qos (omitted when negative) through NBIRTH, NDATA, DBIRTH, DDATA and a rebirth, and returns every PUBLISH's flags.
func outdataRunWithQoS(qos int) (outputSettings, *outdataFlagRecorder) {
	proxy := newFaultProxy()
	recorder := newOutdataFlagRecorder()
	proxy.setPluginRule(recorder.rule)
	settings := newOutputSettings(proxy.url())
	settings.topLevel = outdataMetricsYAML(outdataMetricConfig{"setpoint", 10, "int64", "value"})
	outputYAML := settings.yaml()
	if qos < 0 {
		outputYAML = strings.Replace(outputYAML, "    qos: 1\n", "", 1)
		Expect(outputYAML).NotTo(ContainSubstring("qos:"))
	} else {
		settings.qos = qos
		outputYAML = settings.yaml()
	}
	watcher := outdataGroupObserver(settings)
	output := startOutput(outputYAML)
	watcher.waitForTopic(settings.topic("NBIRTH"), 1)
	outdataWaitForNCMDSubscription(output, 1)

	Expect(output.send(nil, `{"value": 1}`)).To(Succeed())
	Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 2}`)).To(Succeed())
	watcher.waitForTopic(settings.topic("NDATA"), 1)
	watcher.waitForTopic(settings.deviceTopic("DDATA", outdataDevice), 1)
	outdataRequestRebirth(settings)
	watcher.waitForTopic(settings.topic("NBIRTH"), 2)
	watcher.waitForTopic(settings.deviceTopic("DBIRTH", outdataDevice), 2)
	return settings, recorder
}

// --- Births ----------------------------------------------------------------

// Sparkplug 2.2 p.14 §7.1; 3.0 principles-birth-certificates-order, message-flow-device-birth-publish-nbirth-wait. Differs from 2.2 and 3.0 (non-default setting).
var _ = Describe("OUT-BIRTH-02: births with identity.device_id", Label(specificationLabel), func() {
	setpoint := outdataMetricConfig{"setpoint", 10, "int64", "sp"}

	It("publishes a DBIRTH in place of the NBIRTH, a second DBIRTH with the first pipeline metric, and repeats one or both on a rebirth request", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.deviceID = "static"
		settings.topLevel = outdataMetricsYAML(setpoint)
		dbirthTopic := settings.deviceTopic("DBIRTH", "static")
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())

		Expect(metricNames(outdataPayloadAt(watcher, dbirthTopic, 0))).To(ConsistOf("bdSeq", "Node Control/Rebirth", "setpoint"))
		outdataWaitForNCMDSubscription(output, 1)

		outdataRequestRebirth(settings)
		Expect(metricNames(outdataPayloadAt(watcher, dbirthTopic, 1))).To(ConsistOf("bdSeq", "Node Control/Rebirth", "setpoint"))
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 21}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "static"), 1)
		Expect(watcher.onTopic(dbirthTopic)).To(HaveLen(3), "the rebirth before any pipeline metric repeats only the first DBIRTH")
		Expect(metricNames(outdataPayloadAt(watcher, dbirthTopic, 2))).To(ConsistOf("setpoint", "temperature"))

		outdataRequestRebirth(settings)
		Expect(metricNames(outdataPayloadAt(watcher, dbirthTopic, 3))).To(ConsistOf("bdSeq", "Node Control/Rebirth", "setpoint"))
		Expect(metricNames(outdataPayloadAt(watcher, dbirthTopic, 4))).To(ConsistOf("setpoint", "temperature"))
		Expect(watcher.onTopic(settings.topic("NBIRTH"))).To(BeEmpty())
	})

	It("publishes only the first DBIRTH after a reconnect, so a DDATA of a dynamic metric follows a DBIRTH that does not list it", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		settings.deviceID = "static"
		dbirthTopic := settings.deviceTopic("DBIRTH", "static")
		ddataTopic := settings.deviceTopic("DDATA", "static")
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(dbirthTopic, 1)
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 21}`)).To(Succeed())
		temperatureAlias := outdataAliasesByName(outdataPayloadAt(watcher, dbirthTopic, 1))["temperature"]
		watcher.waitForTopic(ddataTopic, 1)

		connections := proxy.connectionCount()
		proxy.dropConnections()
		outdataAwaitNewConnection(proxy, connections)
		Expect(metricNames(outdataPayloadAt(watcher, dbirthTopic, 2))).To(ConsistOf("bdSeq", "Node Control/Rebirth"))
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 22}`)).To(Succeed())
		ddata := outdataPayloadAt(watcher, ddataTopic, 1)

		Expect(watcher.onTopic(dbirthTopic)).To(HaveLen(3))
		Expect(ddata.Metrics).To(HaveLen(1))
		Expect(ddata.Metrics[0].GetAlias()).To(Equal(temperatureAlias))
	})
})

// Sparkplug 2.2 p.58 §16.1; 3.0 topics-nbirth-timestamp, payloads-nbirth-timestamp, topics-nbirth-bdseq-included and 8 more. Same as 2.2 and 3.0.
var _ = Describe("OUT-BIRTH-04: the content of the NBIRTH", Label(specificationLabel), func() {
	It("holds a payload timestamp, seq, bdSeq with alias 0, Node Control/Rebirth false, and every configured metric with a value or is_null", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(
			outdataMetricConfig{"counter", 10, "int64", "count"},
			outdataMetricConfig{"label", 11, "string", "text"},
		)
		watcher := outdataGroupObserver(settings)
		started := time.Now().UnixMilli()
		output := startOutput(settings.yaml())

		nbirth := outdataPayloadAt(watcher, settings.topic("NBIRTH"), 0)
		Expect(nbirth.Timestamp).NotTo(BeNil())
		outdataExpectBetween(nbirth.GetTimestamp(), started, time.Now().UnixMilli(), "payload timestamp")
		Expect(nbirth.Seq).NotTo(BeNil())
		Expect(metricNames(nbirth)).To(ConsistOf("bdSeq", "Node Control/Rebirth", "counter", "label"))
		bdSeq := metricNamed(nbirth, "bdSeq")
		Expect(bdSeq.Alias).NotTo(BeNil())
		Expect(bdSeq.GetAlias()).To(BeZero())
		Expect(bdSeq.GetValue()).To(BeAssignableToTypeOf(&sparkplugb.Payload_Metric_LongValue{}))
		rebirth := metricNamed(nbirth, "Node Control/Rebirth")
		Expect(rebirth.GetDatatype()).To(Equal(outdataBoolean))
		Expect(rebirth.GetValue()).To(BeAssignableToTypeOf(&sparkplugb.Payload_Metric_BooleanValue{}))
		Expect(rebirth.GetBooleanValue()).To(BeFalse())
		for _, name := range []string{"counter", "label"} {
			configured := metricNamed(nbirth, name)
			Expect(configured.Datatype).NotTo(BeNil(), name)
			Expect(configured.Alias).NotTo(BeNil(), name)
			Expect(configured.GetIsNull()).To(BeTrue(), name)
		}
		Expect(metricNamed(nbirth, "counter").GetAlias()).To(Equal(uint64(10)))
		Expect(metricNamed(nbirth, "counter").GetDatatype()).To(Equal(outdataInt64))
		Expect(metricNamed(nbirth, "label").GetDatatype()).To(Equal(outdataString))

		outdataWaitForNCMDSubscription(output, 1)
		Expect(output.send(nil, `{"count": 7}`)).To(Succeed())
		watcher.waitForTopic(settings.topic("NDATA"), 1)
		outdataRequestRebirth(settings)
		rebirthBirth := outdataPayloadAt(watcher, settings.topic("NBIRTH"), 1)
		Expect(metricNamed(rebirthBirth, "counter").GetIsNull()).To(BeFalse())
		Expect(metricNamed(rebirthBirth, "counter").GetLongValue()).To(Equal(uint64(7)))
		Expect(metricNamed(rebirthBirth, "label").GetIsNull()).To(BeTrue())
	})
})

// Sparkplug 2.2 p.58 §16.1; 3.0 operational-behavior-data-commands-rebirth-name-aliases. Differs from 3.0 only.
var _ = Describe("OUT-BIRTH-05: the alias of Node Control/Rebirth", Label(specificationLabel), func() {
	It("is 1 in the NBIRTH", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		watcher := outdataGroupObserver(settings)
		startOutput(settings.yaml())

		rebirth := metricNamed(outdataPayloadAt(watcher, settings.topic("NBIRTH"), 0), "Node Control/Rebirth")
		Expect(rebirth.Alias).NotTo(BeNil())
		Expect(rebirth.GetAlias()).To(Equal(uint64(1)))
	})
})

// Sparkplug 2.2 p.47 §15.1.2; 3.0 payloads-name-birth-data-requirement. Differs from 3.0 only.
var _ = Describe("OUT-BIRTH-06: metric timestamps in births", Label(specificationLabel), func() {
	It("leaves them out for bdSeq and Node Control/Rebirth and sets the publish time on every other birth metric, also when the message has timestamp_ms", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(outdataMetricConfig{"configured", 10, "int64", "value"})
		dbirthTopic := settings.deviceTopic("DBIRTH", outdataDevice)
		watcher := outdataGroupObserver(settings)
		beforeConnect := time.Now().UnixMilli()
		output := startOutput(settings.yaml())

		nbirth := outdataPayloadAt(watcher, settings.topic("NBIRTH"), 0)
		afterNBIRTH := time.Now().UnixMilli()
		Expect(metricNamed(nbirth, "bdSeq").Timestamp).To(BeNil())
		Expect(metricNamed(nbirth, "Node Control/Rebirth").Timestamp).To(BeNil())
		Expect(metricNamed(nbirth, "configured").Timestamp).NotTo(BeNil())
		outdataExpectBetween(metricNamed(nbirth, "configured").GetTimestamp(), beforeConnect, afterNBIRTH, "configured metric in the NBIRTH")

		beforeSend := time.Now().UnixMilli()
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 21, "timestamp_ms": 1000}`)).To(Succeed())
		dbirth := outdataPayloadAt(watcher, dbirthTopic, 0)
		afterDBIRTH := time.Now().UnixMilli()
		Expect(metricNames(dbirth)).To(ConsistOf("configured", "temperature"))
		for _, metric := range dbirth.Metrics {
			Expect(metric.Timestamp).NotTo(BeNil(), metric.GetName())
			outdataExpectBetween(metric.GetTimestamp(), beforeSend, afterDBIRTH, metric.GetName()+" in the DBIRTH")
		}
		ddata := outdataPayloadAt(watcher, settings.deviceTopic("DDATA", outdataDevice), 0)
		Expect(ddata.Metrics[0].GetTimestamp()).To(Equal(uint64(1000)), "the DDATA carries timestamp_ms")
	})
})

// Sparkplug 2.2 p.16 §7.3.1, p.59 §16.2; 3.0 topics-dbirth-topic, topics-dbirth-seq, topics-dbirth-timestamp and 8 more. Same as 2.2 and 3.0.
var _ = Describe("OUT-BIRTH-08: the DBIRTH of a device's first message", Label(specificationLabel), func() {
	It("follows the NBIRTH and holds a timestamp, the next seq, the configured metrics with their last value and the device metrics", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(outdataMetricConfig{"setpoint", 10, "int64", "sp"})
		nbirthTopic := settings.topic("NBIRTH")
		dbirthTopic := settings.deviceTopic("DBIRTH", outdataDevice)
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		Expect(output.send(nil, `{"sp": 5}`)).To(Succeed())
		watcher.waitForTopic(settings.topic("NDATA"), 1)

		beforeSend := time.Now().UnixMilli()
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 21}`)).To(Succeed())
		dbirth := outdataPayloadAt(watcher, dbirthTopic, 0)
		watcher.waitForTopic(ddataTopic, 1)
		topics := watcher.topics()
		Expect(indexOfTopic(topics, nbirthTopic)).To(BeNumerically("<", indexOfTopic(topics, dbirthTopic)))
		Expect(indexOfTopic(topics, dbirthTopic)).To(BeNumerically("<", indexOfTopic(topics, ddataTopic)))

		Expect(dbirth.Timestamp).NotTo(BeNil())
		outdataExpectBetween(dbirth.GetTimestamp(), beforeSend, time.Now().UnixMilli(), "payload timestamp")
		Expect(dbirth.GetSeq()).To(Equal(uint64(2)), "NBIRTH seq 0, NDATA seq 1")
		Expect(metricNames(dbirth)).To(ConsistOf("setpoint", "temperature"))
		setpoint := metricNamed(dbirth, "setpoint")
		Expect(setpoint.GetAlias()).To(Equal(uint64(10)))
		Expect(setpoint.GetDatatype()).To(Equal(outdataInt64))
		Expect(setpoint.GetLongValue()).To(Equal(uint64(5)))
		Expect(setpoint.Timestamp).NotTo(BeNil())
		temperature := metricNamed(dbirth, "temperature")
		Expect(temperature.Alias).NotTo(BeNil())
		Expect(temperature.GetDatatype()).To(Equal(outdataInt64))
		Expect(temperature.GetLongValue()).To(Equal(uint64(21)))
		Expect(temperature.Timestamp).NotTo(BeNil())

		// the next DBIRTH of the device lists temperature with its last published value
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 22}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "pressure"), `{"value": 3}`)).To(Succeed())
		later := outdataPayloadAt(watcher, dbirthTopic, 1)
		Expect(metricNames(later)).To(ConsistOf("setpoint", "temperature", "pressure"))
		Expect(metricNamed(later, "temperature").GetLongValue()).To(Equal(uint64(22)))
	})
})

// Sparkplug 2.2 p.59 §16.2; 3.0 topics-dbirth-metric-reqs, operational-behavior-data-publish-dbirth. Differs from 2.2 and 3.0 (failure).
var _ = Describe("OUT-BIRTH-09: a new metric for a known device", Label(specificationLabel), func() {
	It("produces a DBIRTH that lists every known metric, before the DDATA with the new metric", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		dbirthTopic := settings.deviceTopic("DBIRTH", outdataDevice)
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		Expect(output.send(tagMessage(outdataLocation, "first"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(ddataTopic, 1)

		Expect(output.send(tagMessage(outdataLocation, "second"), `{"value": 2}`)).To(Succeed())
		ddata := outdataPayloadAt(watcher, ddataTopic, 1)
		dbirth := outdataPayloadAt(watcher, dbirthTopic, 1)
		Expect(metricNames(dbirth)).To(ConsistOf("first", "second"))
		Expect(ddata.Metrics).To(HaveLen(1))
		Expect(ddata.Metrics[0].GetAlias()).To(Equal(outdataAliasesByName(dbirth)["second"]))
		topics := watcher.topics()
		Expect(lastIndexOfTopic(topics, dbirthTopic)).To(BeNumerically("<", lastIndexOfTopic(topics, ddataTopic)))
		Expect(lastIndexOfTopic(topics, dbirthTopic)).To(BeNumerically(">", indexOfTopic(topics, ddataTopic)))
	})

	It("returns an error when that DBIRTH publish fails, and a retry of the message publishes only the DDATA with an alias no DBIRTH defined", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		settings.qos = 0
		dbirthTopic := settings.deviceTopic("DBIRTH", outdataDevice)
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		Expect(output.send(tagMessage(outdataLocation, "first"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(ddataTopic, 1)

		stopReadingAtLargePublish(proxy, dbirthTopic)
		connections := proxy.connectionCount()
		largeMessage := `{"value": "` + bigString(blockingValueSize) + `"}`
		failed := output.sendInBackground(tagMessage(outdataLocation, "large"), largeMessage)
		Eventually(proxy.stopReading, 60*time.Second).Should(Receive(),
			"could not set the test up: the output wrote no large DBIRTH, so the proxy never stopped reading")
		proxy.setPluginRule(nil)
		proxy.dropConnections()
		var writeError error
		Eventually(failed, 30*time.Second).Should(Receive(&writeError))
		Expect(writeError).To(MatchError(ContainSubstring("failed to publish DBIRTH message")))
		outdataAwaitNewConnection(proxy, connections)
		outdataAwaitPrecondition(watcher, settings.topic("NBIRTH"), 2, "the output published no NBIRTH on the new connection")

		Expect(output.send(tagMessage(outdataLocation, "large"), largeMessage)).To(Succeed())
		retried := outdataPayloadAt(watcher, ddataTopic, 1)
		Expect(retried.Metrics).To(HaveLen(1))
		Expect(retried.Metrics[0].GetStringValue()).To(HaveLen(blockingValueSize))
		births := watcher.onTopic(dbirthTopic)
		Expect(births).To(HaveLen(1))
		Expect(outdataMetricWithAlias(decodeSparkplug(births[0].Payload), retried.Metrics[0].GetAlias())).To(BeNil())
		AddReportEntry("alias of the retried DDATA", retried.Metrics[0].GetAlias())
	})
})

// Sparkplug 2.2 p.16 §7.3.1, p.15 §7.1.2; 3.0 payloads-dbirth-order, payloads-ddata-order, payloads-ndata-order. Differs from 2.2 and 3.0.
var _ = Describe("OUT-BIRTH-10: devices after a reconnect", Label(specificationLabel), func() {
	It("publishes no DBIRTH for a device that got one before, so its next DDATA follows the NBIRTH without a DBIRTH", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		nbirthTopic := settings.topic("NBIRTH")
		dbirthTopic := settings.deviceTopic("DBIRTH", outdataDevice)
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(ddataTopic, 1)

		connections := proxy.connectionCount()
		proxy.dropConnections()
		outdataAwaitNewConnection(proxy, connections)
		outdataAwaitPrecondition(watcher, nbirthTopic, 2, "the output published no NBIRTH on the new connection")
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 2}`)).To(Succeed())
		watcher.waitForTopic(ddataTopic, 2)

		Expect(watcher.onTopic(dbirthTopic)).To(HaveLen(1))
		var secondConnectionTopics []string
		for _, event := range proxy.pluginPublishes(2) {
			secondConnectionTopics = append(secondConnectionTopics, event.topic)
		}
		Expect(secondConnectionTopics).To(Equal([]string{nbirthTopic, ddataTopic}))
	})
})

// Sparkplug 2.2 no rule; 3.0 payloads-dbirth-order. Differs from 3.0 only.
var _ = Describe("OUT-BIRTH-11: a device that appears mid-session", Label(specificationLabel), func() {
	It("gets its DBIRTH when its first message arrives, after DDATA of other devices", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		lineOneData := settings.deviceTopic("DDATA", outdataDevice)
		lineTwoBirth := settings.deviceTopic("DBIRTH", "plant:line2")
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 2}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line2", "temperature"), `{"value": 3}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "plant:line2"), 1)

		topics := watcher.topics()
		Expect(indexOfTopic(topics, lineTwoBirth)).To(BeNumerically(">", lastIndexOfTopic(topics, lineOneData)))
		Expect(watcher.onTopic(lineOneData)).To(HaveLen(2))
	})
})

// Sparkplug 2.2 no rule; 3.0 topics-nbirth-mqtt, topics-dbirth-mqtt, message-flow-edge-node-birth-publish-nbirth-qos and 7 more. Differs from 3.0 only.
var _ = Describe("OUT-BIRTH-12: QoS and retain of NBIRTH and DBIRTH", Label(specificationLabel), func() {
	DescribeTable("publishes the births with QoS mqtt.qos and retain true",
		func(configuredQoS int, expectedQoS byte) {
			settings, recorder := outdataRunWithQoS(configuredQoS)
			expected := outdataPublishFlags{qos: expectedQoS, retain: true}
			Expect(recorder.flags(settings.topic("NBIRTH"))).To(Equal([]outdataPublishFlags{expected, expected}))
			Expect(recorder.flags(settings.deviceTopic("DBIRTH", outdataDevice))).To(Equal([]outdataPublishFlags{expected, expected}))

			late := outdataGroupObserver(settings)
			Expect(late.waitForTopic(settings.topic("NBIRTH"), 1)[0].Retained).To(BeTrue())
			Expect(late.waitForTopic(settings.deviceTopic("DBIRTH", outdataDevice), 1)[0].Retained).To(BeTrue())
		},
		Entry("mqtt.qos not set (default 1)", -1, byte(1)),
		Entry("mqtt.qos 0", 0, byte(0)),
		Entry("mqtt.qos 1", 1, byte(1)),
		Entry("mqtt.qos 2", 2, byte(2)),
	)
})

// --- DATA, sequence numbers and aliases ------------------------------------

// Sparkplug 2.2 p.15 §7.2, p.16 §7.4, p.46 §15.1.1, p.59 §16.3, p.59; 3.0 topics-ndata-topic, topics-ddata-topic, topics-ndata-seq-num and 11 more. Differs from 2.2 and 3.0 (failure).
var _ = Describe("OUT-DATA-01: DATA topics and the shared seq counter", Label(specificationLabel), func() {
	It("publishes DDATA and NDATA on their topics with a timestamp and the next seq of one counter that wraps from 255 to 0", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		settings.topLevel = outdataMetricsYAML(outdataMetricConfig{"setpoint", 10, "int64", "value"})
		nbirthTopic := settings.topic("NBIRTH")
		ndataTopic := settings.topic("NDATA")
		dbirthTopic := settings.deviceTopic("DBIRTH", outdataDevice)
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(nbirthTopic, 1)

		for index := range 262 {
			payload := fmt.Sprintf(`{"value": %d}`, index)
			if index%2 == 0 {
				Expect(output.send(tagMessage(outdataLocation, "temperature"), payload)).To(Succeed())
			} else {
				Expect(output.send(nil, payload)).To(Succeed())
			}
		}

		publishes := proxy.pluginPublishes(1)
		Expect(publishes).To(HaveLen(1 + 1 + 262))
		var sequence []uint64
		for _, publish := range publishes {
			Expect(publish.topic).To(BeElementOf(nbirthTopic, dbirthTopic, ndataTopic, ddataTopic))
			payload := decodeSparkplug(publish.payload)
			Expect(payload.Timestamp).NotTo(BeNil(), publish.topic)
			Expect(payload.Seq).NotTo(BeNil(), publish.topic)
			sequence = append(sequence, payload.GetSeq())
		}
		Expect(sequence[0]).To(BeZero())
		wraps := 0
		for index := 1; index < len(sequence); index++ {
			Expect(sequence[index]).To(Equal((sequence[index-1]+1)%256), "seq after %d at position %d", sequence[index-1], index)
			if sequence[index] == 0 {
				wraps++
			}
		}
		Expect(wraps).To(Equal(1))
		Expect(watcher.waitForTopic(ndataTopic, 131)).To(HaveLen(131))
		Expect(watcher.waitForTopic(ddataTopic, 131)).To(HaveLen(131))
	})
})

// Sparkplug 2.2 p.43 §14.2, p.47 §15.1.2; 3.0 payloads-alias-data-cmd-requirement, payloads-name-requirement. Same as 2.2 and 3.0.
var _ = Describe("OUT-DATA-02: DATA metrics carry the alias and no name", Label(specificationLabel), func() {
	It("leaves out the name in NDATA and DDATA metrics and sets the alias of the birth", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(outdataMetricConfig{"setpoint", 10, "int64", "value"})
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(nil, `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 2}`)).To(Succeed())
		ndata := outdataPayloadAt(watcher, settings.topic("NDATA"), 0)
		ddata := outdataPayloadAt(watcher, settings.deviceTopic("DDATA", outdataDevice), 0)
		dbirth := outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", outdataDevice), 0)

		Expect(ndata.Metrics).To(HaveLen(1))
		Expect(ndata.Metrics[0].Name).To(BeNil())
		Expect(ndata.Metrics[0].Alias).NotTo(BeNil())
		Expect(ndata.Metrics[0].GetAlias()).To(Equal(uint64(10)))
		Expect(ddata.Metrics).To(HaveLen(1))
		Expect(ddata.Metrics[0].Name).To(BeNil())
		Expect(ddata.Metrics[0].Alias).NotTo(BeNil())
		Expect(ddata.Metrics[0].GetAlias()).To(Equal(outdataAliasesByName(dbirth)["temperature"]))
	})
})

// Sparkplug 2.2 no rule; 3.0 payloads-metric-datatype-not-req. Differs from 3.0 only (SHOULD).
var _ = Describe("OUT-DATA-03: DATA metrics carry a datatype", Label(specificationLabel), func() {
	It("sets the datatype of the birth on NDATA and DDATA metrics", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(outdataMetricConfig{"setpoint", 10, "string", "value"})
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(nil, `{"value": "on"}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 2.5}`)).To(Succeed())
		ndata := outdataPayloadAt(watcher, settings.topic("NDATA"), 0)
		ddata := outdataPayloadAt(watcher, settings.deviceTopic("DDATA", outdataDevice), 0)
		dbirth := outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", outdataDevice), 0)

		Expect(ndata.Metrics[0].Datatype).NotTo(BeNil())
		Expect(ndata.Metrics[0].GetDatatype()).To(Equal(outdataString))
		Expect(ddata.Metrics[0].Datatype).NotTo(BeNil())
		Expect(ddata.Metrics[0].GetDatatype()).To(Equal(metricNamed(dbirth, "temperature").GetDatatype()))
		Expect(ddata.Metrics[0].GetDatatype()).To(Equal(outdataDouble))
	})
})

// Sparkplug 2.2 p.47 §15.1.2; 3.0 payloads-name-birth-data-requirement. Same as 2.2 and 3.0.
var _ = Describe("OUT-DATA-04: DATA metric timestamps", Label(specificationLabel), func() {
	const publishTime uint64 = 0

	type timestampCase struct {
		description string
		// a string is sent as JSON bytes, anything else as a Go value
		content  any
		expected uint64
	}

	It("takes timestamp_ms when it is a JSON integer, a Go int, int64 or float64, or a string of decimal digits, and the publish time otherwise", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		cases := []timestampCase{
			{"JSON integer", `{"value": 1, "timestamp_ms": 1700000000001}`, 1700000000001},
			{"string of decimal digits", `{"value": 1, "timestamp_ms": "1700000000002"}`, 1700000000002},
			{"JSON integer far in the past, not checked for range", `{"value": 1, "timestamp_ms": 1}`, 1},
			{"negative JSON integer, converted to an unsigned integer", `{"value": 1, "timestamp_ms": -1}`, math.MaxUint64},
			{"Go int", map[string]any{"value": 1, "timestamp_ms": int(1700000000003)}, 1700000000003},
			{"Go int64", map[string]any{"value": 1, "timestamp_ms": int64(1700000000004)}, 1700000000004},
			{"Go float64", map[string]any{"value": 1, "timestamp_ms": float64(1700000000005)}, 1700000000005},
			{"JSON number with a fraction", `{"value": 1, "timestamp_ms": 1700000000006.5}`, publishTime},
			{"JSON number with an exponent", `{"value": 1, "timestamp_ms": 1.7e12}`, publishTime},
			{"string that is not decimal digits", `{"value": 1, "timestamp_ms": "2023-11-14T22:13:20Z"}`, publishTime},
			{"Go uint64", map[string]any{"value": 1, "timestamp_ms": uint64(1700000000007)}, publishTime},
			{"Go int32", map[string]any{"value": 1, "timestamp_ms": int32(1700000)}, publishTime},
			{"Go float32", map[string]any{"value": 1, "timestamp_ms": float32(1700000000008)}, publishTime},
			{"no timestamp_ms", `{"value": 1}`, publishTime},
		}
		for index, testCase := range cases {
			before := time.Now().UnixMilli()
			var sendError error
			if json, isJSON := testCase.content.(string); isJSON {
				sendError = output.send(tagMessage(outdataLocation, "temperature"), json)
			} else {
				sendError = outdataSendStructured(output, tagMessage(outdataLocation, "temperature"), testCase.content)
			}
			Expect(sendError).NotTo(HaveOccurred(), testCase.description)
			ddata := outdataPayloadAt(watcher, ddataTopic, index)
			after := time.Now().UnixMilli()
			Expect(ddata.Metrics).To(HaveLen(1), testCase.description)
			Expect(ddata.Metrics[0].Timestamp).NotTo(BeNil(), testCase.description)
			if testCase.expected == publishTime {
				outdataExpectBetween(ddata.Metrics[0].GetTimestamp(), before, after, testCase.description)
				continue
			}
			Expect(ddata.Metrics[0].GetTimestamp()).To(Equal(testCase.expected), testCase.description)
		}
	})
})

// Sparkplug 2.2 p.59 §16.3, p.60 §16.4, p.64 §17.3, p.65 §17.4, p.15 §7.2, p.16 §7.4, p.25 §8.3; 3.0 principles-rbe-recommended, operational-behavior-data-publish-nbirth-change, operational-behavior-data-publish-dbirth-change and 2 more. Differs from 3.0 only (SHOULD).
var _ = Describe("OUT-DATA-05: one DATA message per pipeline message", Label(specificationLabel), func() {
	It("publishes unchanged values again, acknowledges a message without a metric without a publish, and fails a payload that is not JSON", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		markerTopic := settings.deviceTopic("DDATA", "plant:marker")
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		for range 3 {
			Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 21}`)).To(Succeed())
		}
		Expect(output.send(map[string]string{"tag_name": "without_location"}, `{"value": 21}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `not json`)).
			To(MatchError(ContainSubstring("failed to get structured message data")))
		Expect(output.send(tagMessage("plant.marker", "temperature"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(markerTopic, 1)

		Expect(watcher.topics()).To(Equal([]string{
			settings.topic("NBIRTH"),
			settings.deviceTopic("DBIRTH", outdataDevice),
			ddataTopic, ddataTopic, ddataTopic,
			settings.deviceTopic("DBIRTH", "plant:marker"),
			markerTopic,
		}))
		for _, message := range watcher.onTopic(ddataTopic) {
			Expect(decodeSparkplug(message.Payload).Metrics[0].GetLongValue()).To(Equal(uint64(21)))
		}
	})
})

// Sparkplug 2.2 no rule; 3.0 topics-ndata-mqtt, topics-ddata-mqtt, payloads-ndata-qos and 3 more. Differs from 3.0 only.
var _ = Describe("OUT-DATA-06: QoS and retain of NDATA and DDATA", Label(specificationLabel), func() {
	DescribeTable("publishes DATA with QoS mqtt.qos and retain false",
		func(configuredQoS int, expectedQoS byte) {
			settings, recorder := outdataRunWithQoS(configuredQoS)
			expected := []outdataPublishFlags{{qos: expectedQoS, retain: false}}
			Expect(recorder.flags(settings.topic("NDATA"))).To(Equal(expected))
			Expect(recorder.flags(settings.deviceTopic("DDATA", outdataDevice))).To(Equal(expected))

			late := outdataGroupObserver(settings)
			late.waitForTopic(settings.deviceTopic("DBIRTH", outdataDevice), 1)
			Consistently(func() []string { return late.topics() }, 500*time.Millisecond).
				ShouldNot(ContainElement(BeElementOf(settings.topic("NDATA"), settings.deviceTopic("DDATA", outdataDevice))))
		},
		Entry("mqtt.qos not set (default 1)", -1, byte(1)),
		Entry("mqtt.qos 0", 0, byte(0)),
		Entry("mqtt.qos 1", 1, byte(1)),
		Entry("mqtt.qos 2", 2, byte(2)),
	)
})

// Sparkplug 2.2 no rule; 3.0 operational-behavior-data-publish-nbirth-order, operational-behavior-data-publish-dbirth-order. Same as 2.2 and 3.0.
var _ = Describe("OUT-DATA-07: at most one value per metric name", Label(specificationLabel), func() {
	It("publishes one metric for two configured metrics with the same name", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(
			outdataMetricConfig{"level", 10, "int64", "first"},
			outdataMetricConfig{"level", 11, "int64", "second"},
		)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(nil, `{"first": 1, "second": 2}`)).To(Succeed())
		ndata := outdataPayloadAt(watcher, settings.topic("NDATA"), 0)
		Expect(ndata.Metrics).To(HaveLen(1))
		AddReportEntry("NDATA metric", fmt.Sprintf("alias %d value %d", ndata.Metrics[0].GetAlias(), ndata.Metrics[0].GetLongValue()))
		AddReportEntry("NBIRTH metrics", fmt.Sprintf("%v", outdataBirthAliases(outdataPayloadAt(watcher, settings.topic("NBIRTH"), 0))))
	})
})

func outdataBirthAliases(payload *sparkplugb.Payload) []string {
	var entries []string
	for _, metric := range payload.Metrics {
		entries = append(entries, fmt.Sprintf("%s=%d", metric.GetName(), metric.GetAlias()))
	}
	return entries
}

// Sparkplug 2.2 p.16 §7.4; 3.0 no tck-id. Differs from 3.0 only (SHOULD).
var _ = Describe("OUT-DATA-08: no aggregation of pipeline messages", Label(specificationLabel), func() {
	It("publishes one DATA message per pipeline message, also for messages that wait while a publish is in flight", func() {
		proxy := newFaultProxy()
		settings := newOutputSettings(proxy.url())
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 0}`)).To(Succeed())
		watcher.waitForTopic(ddataTopic, 1)

		// holding the PUBACK keeps the QoS 1 publish of value 1 in flight
		pubackHeld := make(chan struct{})
		releasePuback := make(chan struct{})
		var holdOnce sync.Once
		proxy.setBrokerRule(func(connection int, packet mqttPacket) (<-chan struct{}, []byte) {
			if packet.head.packetType != mqttPacketPuback || proxy.pluginPublishTopic(connection, packet.packetID) != ddataTopic {
				return nil, nil
			}
			var hold <-chan struct{}
			holdOnce.Do(func() {
				hold = releasePuback
				close(pubackHeld)
			})
			return hold, nil
		})
		DeferCleanup(func() {
			select {
			case <-releasePuback:
			default:
				close(releasePuback)
			}
		})
		inFlight := output.sendInBackground(tagMessage(outdataLocation, "temperature"), `{"value": 1}`)
		Eventually(pubackHeld, 30*time.Second).Should(BeClosed(),
			"could not set the test up: the proxy never held the PUBACK of the second DDATA")

		results := []<-chan error{inFlight}
		for index := 2; index <= 6; index++ {
			results = append(results, output.sendInBackground(tagMessage(outdataLocation, "temperature"), fmt.Sprintf(`{"value": %d}`, index)))
		}
		completed := func() int {
			count := 0
			for _, result := range results {
				count += len(result)
			}
			return count
		}
		Consistently(completed, time.Second, 20*time.Millisecond).Should(BeZero(),
			"could not set the test up: a message completed while the PUBACK of the second DDATA was held")
		Expect(watcher.onTopic(ddataTopic)).To(HaveLen(2), "could not set the test up: a DDATA reached the broker while the PUBACK was held")
		close(releasePuback)
		for _, result := range results {
			Eventually(result, 30*time.Second).Should(Receive(BeNil()))
		}

		published := watcher.waitForTopic(ddataTopic, 7)
		Expect(published).To(HaveLen(7))
		var values []uint64
		for _, message := range published {
			payload := decodeSparkplug(message.Payload)
			Expect(payload.Metrics).To(HaveLen(1))
			values = append(values, payload.Metrics[0].GetLongValue())
		}
		Expect(values).To(ConsistOf(uint64(0), uint64(1), uint64(2), uint64(3), uint64(4), uint64(5), uint64(6)))
	})
})

// Sparkplug 2.2 p.47 §15.1.2; 3.0 payloads-alias-uniqueness. Differs from 2.2 and 3.0.
var _ = Describe("OUT-ALIAS-02: one alias per metric name", Label(specificationLabel), func() {
	It("gives the same metric name under two devices the same alias", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		// line2 sends another metric first, so a per-device alias counter would give temperature a different alias there
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line2", "pressure"), `{"value": 2}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line2", "temperature"), `{"value": 3}`)).To(Succeed())
		lineOneBirth := outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", outdataDevice), 0)
		lineTwoBirth := outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", "plant:line2"), 1)
		lineOneData := outdataPayloadAt(watcher, settings.deviceTopic("DDATA", outdataDevice), 0)
		lineTwoData := outdataPayloadAt(watcher, settings.deviceTopic("DDATA", "plant:line2"), 1)

		Expect(metricNamed(lineOneBirth, "temperature")).NotTo(BeNil())
		Expect(metricNamed(lineTwoBirth, "temperature")).NotTo(BeNil())
		alias := metricNamed(lineOneBirth, "temperature").GetAlias()
		Expect(metricNamed(lineTwoBirth, "pressure").GetAlias()).NotTo(Equal(alias))
		Expect(metricNamed(lineTwoBirth, "temperature").GetAlias()).To(Equal(alias))
		Expect(lineOneData.Metrics[0].GetAlias()).To(Equal(alias))
		Expect(lineTwoData.Metrics[0].GetAlias()).To(Equal(alias))
	})
})

// Sparkplug 2.2 p.47 §15.1.2; 3.0 payloads-alias-uniqueness. Differs from 2.2 and 3.0 (non-default setting).
var _ = Describe("OUT-ALIAS-03: configured aliases are not checked", Label(specificationLabel), func() {
	It("accepts aliases 0, 1, duplicates and negative numbers and lists them in the NBIRTH and in every DBIRTH", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(
			outdataMetricConfig{"zero", 0, "int64", "z"},
			outdataMetricConfig{"one", 1, "int64", "o"},
			outdataMetricConfig{"duplicate_a", 5, "int64", "a"},
			outdataMetricConfig{"duplicate_b", 5, "int64", "b"},
			outdataMetricConfig{"negative", -2, "int64", "n"},
		)
		expected := map[string]uint64{"zero": 0, "one": 1, "duplicate_a": 5, "duplicate_b": 5, "negative": math.MaxUint64 - 1}
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())

		nbirth := outdataPayloadAt(watcher, settings.topic("NBIRTH"), 0)
		nbirthAliases := outdataAliasesByName(nbirth)
		Expect(nbirthAliases).To(HaveKeyWithValue("bdSeq", uint64(0)))
		Expect(nbirthAliases).To(HaveKeyWithValue("Node Control/Rebirth", uint64(1)))
		for name, alias := range expected {
			Expect(nbirthAliases).To(HaveKeyWithValue(name, alias))
		}

		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line2", "temperature"), `{"value": 2}`)).To(Succeed())
		for _, device := range []string{outdataDevice, "plant:line2"} {
			dbirthAliases := outdataAliasesByName(outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", device), 0))
			for name, alias := range expected {
				Expect(dbirthAliases).To(HaveKeyWithValue(name, alias), device)
			}
		}

		// two configured metrics with the same alias share one DATA message
		Expect(output.send(nil, `{"a": 1, "b": 2}`)).To(Succeed())
		ndata := outdataPayloadAt(watcher, settings.topic("NDATA"), 0)
		Expect(ndata.Metrics).To(HaveLen(2))
		Expect(ndata.Metrics[0].GetAlias()).To(Equal(uint64(5)))
		Expect(ndata.Metrics[1].GetAlias()).To(Equal(uint64(5)))
	})

	It("describes the alias field with the range 1-65535", func() {
		var specification string
		service.GlobalEnvironment().WalkOutputs(func(name string, view *service.ConfigView) {
			if name != "sparkplug_b" {
				return
			}
			formatted, err := view.FormatJSON()
			Expect(err).NotTo(HaveOccurred())
			specification = string(formatted)
		})
		Expect(specification).To(ContainSubstring("Numeric alias for this metric (1-65535)"))
	})
})

// --- Identifiers and topics ------------------------------------------------

// Sparkplug 2.2 p.12 §6.1; 3.0 topic-structure, topic-structure-namespace-a, topic-structure-namespace-device-id-associated-message-types and 4 more. Same as 2.2 and 3.0.
var _ = Describe("OUT-ID-01: topic structure", Label(specificationLabel), func() {
	deviceMessageTypes := map[string]bool{"DBIRTH": true, "DDATA": true, "DDEATH": true}

	expectTopicStructure := func(topics []string, settings outputSettings, device string) {
		for _, topic := range topics {
			levels := strings.Split(topic, "/")
			Expect(levels[0]).To(Equal("spBv1.0"), topic)
			Expect(levels[1]).To(Equal(settings.groupID), topic)
			Expect(levels[3]).To(Equal(settings.edgeNodeID), topic)
			if deviceMessageTypes[levels[2]] {
				Expect(levels).To(HaveLen(5), topic)
				Expect(levels[4]).To(Equal(device), topic)
				continue
			}
			Expect(levels).To(HaveLen(4), topic)
		}
	}

	It("puts a device ID only on DBIRTH and DDATA without identity.device_id", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(outdataMetricConfig{"setpoint", 10, "int64", "value"})
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		Expect(output.send(nil, `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 2}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", outdataDevice), 1)
		output.stop()
		watcher.waitForTopic(settings.topic("NDEATH"), 1)

		var types []string
		for _, topic := range watcher.topics() {
			types = append(types, strings.Split(topic, "/")[2])
		}
		Expect(types).To(ConsistOf("NBIRTH", "NDATA", "DBIRTH", "DDATA", "NDEATH"))
		expectTopicStructure(watcher.topics(), settings, outdataDevice)
	})

	It("puts the device ID on DBIRTH, DDATA and DDEATH with identity.device_id", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.deviceID = "static"
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.deviceTopic("DBIRTH", "static"), 1)
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 2}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "static"), 1)
		output.stop()
		watcher.waitForTopic(settings.deviceTopic("DDEATH", "static"), 1)

		var types []string
		for _, topic := range watcher.topics() {
			types = append(types, strings.Split(topic, "/")[2])
		}
		Expect(types).To(ConsistOf("DBIRTH", "DBIRTH", "DDATA", "DDEATH"))
		expectTopicStructure(watcher.topics(), settings, "static")
	})
})

// Sparkplug 2.2 p.46 §15.1.2; 3.0 no tck-id. Differs from 2.2 and 3.0 (SHOULD).
var _ = Describe("OUT-ID-03: the metric name separator", Label(specificationLabel), func() {
	It("joins the virtual path and the tag name with colons", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		metadata := tagMessage(outdataLocation, "temperature")
		metadata["virtual_path"] = "motor.diagnostics"
		Expect(output.send(metadata, `{"value": 1}`)).To(Succeed())
		dbirth := outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", outdataDevice), 0)
		Expect(metricNames(dbirth)).To(ConsistOf("motor:diagnostics:temperature"))
	})
})

// Sparkplug 2.2 no rule; 3.0 case-sensitivity-sparkplug-ids, case-sensitivity-metric-names. Differs from 3.0 only (SHOULD).
var _ = Describe("OUT-ID-04: IDs and metric names that differ only in letter case", Label(specificationLabel), func() {
	It("publishes them as separate edge nodes, devices and metrics", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		upperSettings := settings
		upperSettings.clientID = uniqueName("output-")
		upperSettings.edgeNodeID = strings.ToUpper(settings.edgeNodeID)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		startOutput(upperSettings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		watcher.waitForTopic(upperSettings.topic("NBIRTH"), 1)

		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "Temperature"), `{"value": 2}`)).To(Succeed())
		Expect(output.send(tagMessage("Plant.Line1", "temperature"), `{"value": 3}`)).To(Succeed())

		lowerDevice := outdataAliasesByName(outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", outdataDevice), 1))
		Expect(lowerDevice).To(HaveKey("temperature"))
		Expect(lowerDevice).To(HaveKey("Temperature"))
		Expect(lowerDevice["temperature"]).NotTo(Equal(lowerDevice["Temperature"]))
		Expect(metricNames(outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", "Plant:Line1"), 0))).To(ConsistOf("temperature"))
		watcher.waitForTopic(settings.deviceTopic("DDATA", "Plant:Line1"), 1)
	})
})

// Sparkplug: not covered.
var _ = Describe("OUT-ID-05: the device ID", Label(specificationLabel), func() {
	It("is the location_path with dots replaced by colons, so a.b and a:b of configured metrics are one device, and a dynamic metric with a colon is dropped", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(outdataMetricConfig{"setpoint", 10, "int64", "value"})
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(tagMessage("enterprise.plant1.line3", "temperature"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "enterprise:plant1:line3"), 1)

		Expect(output.send(map[string]string{"location_path": "a.b"}, `{"value": 1}`)).To(Succeed())
		Expect(output.send(map[string]string{"location_path": "a:b"}, `{"value": 2}`)).To(Succeed())
		Expect(output.send(tagMessage("c:d", "temperature"), `{"value": 3}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.marker", "temperature"), `{"value": 4}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "plant:marker"), 1)

		Expect(watcher.onTopic(settings.deviceTopic("DBIRTH", "a:b"))).To(HaveLen(1))
		Expect(watcher.onTopic(settings.deviceTopic("DDATA", "a:b"))).To(HaveLen(2))
		Expect(watcher.onTopic(settings.deviceTopic("DBIRTH", "c:d"))).To(BeEmpty())
		Expect(watcher.onTopic(settings.deviceTopic("DDATA", "c:d"))).To(BeEmpty())
	})

	It("is identity.device_id when it is set, whatever location_path is", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.deviceID = "static"
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.deviceTopic("DBIRTH", "static"), 1)

		Expect(output.send(tagMessage("enterprise.plant1.line3", "temperature"), `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage("enterprise.plant2", "temperature"), `{"value": 2}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "static"), 2)
		for _, topic := range watcher.topics() {
			Expect(topic).To(HaveSuffix("/static"))
		}
	})
})

// Sparkplug 2.2 p.46 §15.1.2; 3.0 no tck-id. Differs from 2.2 and 3.0 (SHOULD).
var _ = Describe("OUT-ID-06: a metric name that is also a folder", Label(specificationLabel), func() {
	It("publishes the metrics motor and motor:temperature side by side", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(tagMessage(outdataLocation, "motor"), `{"value": 1}`)).To(Succeed())
		folder := tagMessage(outdataLocation, "temperature")
		folder["virtual_path"] = "motor"
		Expect(output.send(folder, `{"value": 2}`)).To(Succeed())

		dbirth := outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", outdataDevice), 1)
		Expect(metricNames(dbirth)).To(ConsistOf("motor", "motor:temperature"))
		watcher.waitForTopic(settings.deviceTopic("DDATA", outdataDevice), 2)
	})
})

// --- From UMH messages to Sparkplug metrics ----------------------------------

// Sparkplug: not covered.
var _ = Describe("OUT-UMH-01: metrics from UMH messages", Label(specificationLabel), func() {
	configured := []outdataMetricConfig{
		{"setpoint", 10, "int64", "sp"},
		{"other", 11, "int64", "value"},
	}

	It("takes a configured metric named in tag_name from value_from, whatever virtual_path and location_path are, and yields nothing when the field is missing", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(configured...)
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		withInvalidPath := map[string]string{"tag_name": "setpoint", "location_path": outdataLocation, "virtual_path": "not valid"}
		Expect(output.send(withInvalidPath, `{"sp": 3, "value": 9}`)).To(Succeed())
		ddata := outdataPayloadAt(watcher, ddataTopic, 0)
		Expect(ddata.Metrics).To(HaveLen(1))
		Expect(ddata.Metrics[0].GetAlias()).To(Equal(uint64(10)))
		Expect(ddata.Metrics[0].GetLongValue()).To(Equal(uint64(3)))

		Expect(output.send(map[string]string{"tag_name": "setpoint"}, `{"sp": 4, "value": 9}`)).To(Succeed())
		ndata := outdataPayloadAt(watcher, settings.topic("NDATA"), 0)
		Expect(ndata.Metrics).To(HaveLen(1))
		Expect(ndata.Metrics[0].GetAlias()).To(Equal(uint64(10)))
		Expect(ndata.Metrics[0].GetLongValue()).To(Equal(uint64(4)))

		Expect(output.send(tagMessage(outdataLocation, "setpoint"), `{"value": 9}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.marker", "marker"), `{"value": 1}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "plant:marker"), 1)
		Expect(watcher.onTopic(ddataTopic)).To(HaveLen(1))
		Expect(output.logs.text()).To(ContainSubstring(`dropping message for tag_name \"setpoint\": configured metric value_from \"sp\" not found`))
	})

	It("names any other tag_name metric from virtual_path and tag_name and takes the first value field, the field named like tag_name, or the bare payload", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		dbirthTopic := settings.deviceTopic("DBIRTH", outdataDevice)
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		withVirtualPath := tagMessage(outdataLocation, "t_value")
		withVirtualPath["virtual_path"] = "motor.diagnostics"
		cases := []struct {
			metadata    map[string]string
			payload     string
			metricName  string
			expectValue func(*sparkplugb.Payload_Metric)
		}{
			{
				withVirtualPath, `{"value": 1, "val": 2, "data": 3, "measurement": 4}`, "motor:diagnostics:t_value",
				func(metric *sparkplugb.Payload_Metric) { Expect(metric.GetLongValue()).To(Equal(uint64(1))) },
			},
			{
				tagMessage(outdataLocation, "t_val"), `{"val": 2, "data": 3, "measurement": 4, "t_val": 9}`, "t_val",
				func(metric *sparkplugb.Payload_Metric) { Expect(metric.GetLongValue()).To(Equal(uint64(2))) },
			},
			{
				tagMessage(outdataLocation, "t_data"), `{"data": 3, "measurement": 4}`, "t_data",
				func(metric *sparkplugb.Payload_Metric) { Expect(metric.GetLongValue()).To(Equal(uint64(3))) },
			},
			{
				tagMessage(outdataLocation, "t_measurement"), `{"measurement": 4, "t_measurement": 9}`, "t_measurement",
				func(metric *sparkplugb.Payload_Metric) { Expect(metric.GetLongValue()).To(Equal(uint64(4))) },
			},
			{
				tagMessage(outdataLocation, "t_field"), `{"t_field": 5, "other": 9}`, "t_field",
				func(metric *sparkplugb.Payload_Metric) { Expect(metric.GetLongValue()).To(Equal(uint64(5))) },
			},
			{
				tagMessage(outdataLocation, "t_number"), `6`, "t_number",
				func(metric *sparkplugb.Payload_Metric) { Expect(metric.GetLongValue()).To(Equal(uint64(6))) },
			},
			{
				tagMessage(outdataLocation, "t_string"), `"text"`, "t_string",
				func(metric *sparkplugb.Payload_Metric) { Expect(metric.GetStringValue()).To(Equal("text")) },
			},
			{
				tagMessage(outdataLocation, "t_bool"), `true`, "t_bool",
				func(metric *sparkplugb.Payload_Metric) { Expect(metric.GetBooleanValue()).To(BeTrue()) },
			},
		}
		for index, testCase := range cases {
			Expect(output.send(testCase.metadata, testCase.payload)).To(Succeed(), testCase.metricName)
			ddata := outdataPayloadAt(watcher, ddataTopic, index)
			dbirth := outdataPayloadAt(watcher, dbirthTopic, index)
			Expect(ddata.Metrics).To(HaveLen(1), testCase.metricName)
			Expect(outdataAliasesByName(dbirth)).To(HaveKeyWithValue(testCase.metricName, ddata.Metrics[0].GetAlias()))
			testCase.expectValue(ddata.Metrics[0])
		}
	})

	It("yields no metric for a tag_name message whose value is not a scalar, that lacks location_path or tag_name, or whose parts do not form a valid UMH topic", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		withMetadata := func(metadata map[string]string, key, value string) map[string]string {
			metadata[key] = value
			return metadata
		}
		dropped := []struct {
			description string
			metadata    map[string]string
			payload     string
		}{
			{"object value", tagMessage(outdataLocation, "t_object"), `{"value": {"a": 1}}`},
			{"no value field", tagMessage(outdataLocation, "t_none"), `{"other": 1}`},
			{"array payload", tagMessage(outdataLocation, "t_array"), `[1, 2]`},
			{"no location_path", map[string]string{"tag_name": "t_nolocation"}, `{"value": 1}`},
			{"space in location_path", tagMessage("plant line1", "t_space"), `{"value": 1}`},
			{"space in tag_name", tagMessage(outdataLocation, "t space"), `{"value": 1}`},
			{"data contract without underscore", withMetadata(tagMessage(outdataLocation, "t_contract"), "data_contract", "historian"), `{"value": 1}`},
			{"space in virtual_path", withMetadata(tagMessage(outdataLocation, "t_virtual"), "virtual_path", "a b"), `{"value": 1}`},
		}
		for _, message := range dropped {
			Expect(output.send(message.metadata, message.payload)).To(Succeed(), message.description)
		}
		// MetaSet deletes a key with an empty value; a Bloblang meta assignment keeps it through MetaSetMut
		emptyTagName := map[string]any{"tag_name": "", "location_path": outdataLocation}
		Expect(outdataSendWithMutableMetadata(output, emptyTagName, `{"value": 1}`)).To(Succeed())
		customContract := withMetadata(tagMessage("plant.marker", "custom"), "data_contract", "_custom")
		Expect(output.send(customContract, `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.marker", "default_contract"), `{"value": 2}`)).To(Succeed())
		watcher.waitForTopic(settings.deviceTopic("DDATA", "plant:marker"), 2)

		Expect(watcher.topics()).To(ConsistOf(
			settings.topic("NBIRTH"),
			settings.deviceTopic("DBIRTH", "plant:marker"),
			settings.deviceTopic("DDATA", "plant:marker"),
			settings.deviceTopic("DBIRTH", "plant:marker"),
			settings.deviceTopic("DDATA", "plant:marker"),
		))
		Expect(output.logs.count("dropping message for tag_name")).To(Equal(len(dropped) + 1))
		Expect(output.logs.text()).To(ContainSubstring(`dropping message for tag_name \"\": cannot derive a metric`))
	})

	It("yields every configured metric whose value_from field a message without tag_name contains", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(
			outdataMetricConfig{"a", 10, "int64", "x"},
			outdataMetricConfig{"b", 11, "int64", "y"},
			outdataMetricConfig{"c", 12, "int64", "z"},
		)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(nil, `{"x": 1, "y": 2}`)).To(Succeed())
		ndata := outdataPayloadAt(watcher, settings.topic("NDATA"), 0)
		var aliases []uint64
		for _, metric := range ndata.Metrics {
			aliases = append(aliases, metric.GetAlias())
		}
		Expect(aliases).To(ConsistOf(uint64(10), uint64(11)))
	})

	It("ignores tag_name with behavior.auto_extract_tag_name false", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(configured...) + "  behavior:\n    auto_extract_tag_name: false\n"
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(tagMessage(outdataLocation, "setpoint"), `{"sp": 3, "value": 9}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 5}`)).To(Succeed())
		first := outdataPayloadAt(watcher, ddataTopic, 0)
		second := outdataPayloadAt(watcher, ddataTopic, 1)
		Expect(outdataAliasList(first)).To(ConsistOf(uint64(10), uint64(11)))
		Expect(outdataAliasList(second)).To(ConsistOf(uint64(11)))
		Expect(metricNames(outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", outdataDevice), 0))).To(ConsistOf("setpoint", "other"))
		Expect(watcher.onTopic(settings.deviceTopic("DBIRTH", outdataDevice))).To(HaveLen(1))
	})
})

func outdataAliasList(payload *sparkplugb.Payload) []uint64 {
	var aliases []uint64
	for _, metric := range payload.Metrics {
		aliases = append(aliases, metric.GetAlias())
	}
	return aliases
}

// --- Value types and conversion --------------------------------------------

// Sparkplug 2.2 p.47 §15.1.2, p.51 §15.2.1; 3.0 payloads-metric-datatype-value-type, payloads-metric-datatype-value. Same as 2.2 and 3.0.
var _ = Describe("OUT-VAL-01: datatypes", Label(specificationLabel), func() {
	It("uses the configured type, Double for an unknown type name, and infers the datatype from the first value of a dynamic metric", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(
			outdataMetricConfig{"configured_int16", 10, "INT16", "a"},
			outdataMetricConfig{"configured_uint8", 11, "uint8", "b"},
			outdataMetricConfig{"configured_unknown", 12, "decimal", "c"},
			outdataMetricConfig{"configured_boolean", 13, "boolean", "d"},
		)
		dbirthTopic := settings.deviceTopic("DBIRTH", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())

		nbirth := outdataPayloadAt(watcher, settings.topic("NBIRTH"), 0)
		Expect(metricNamed(nbirth, "configured_int16").GetDatatype()).To(Equal(outdataInt16))
		Expect(metricNamed(nbirth, "configured_uint8").GetDatatype()).To(Equal(outdataUInt8))
		Expect(metricNamed(nbirth, "configured_unknown").GetDatatype()).To(Equal(outdataDouble))
		Expect(metricNamed(nbirth, "configured_boolean").GetDatatype()).To(Equal(outdataBoolean))

		inferred := []struct {
			name     string
			content  any
			datatype uint32
		}{
			{"json_integer", `{"value": 5}`, outdataInt64},
			{"json_negative_integer", `{"value": -5}`, outdataInt64},
			{"json_exponent", `{"value": 1e3}`, outdataInt64},
			{"json_fraction", `{"value": 5.5}`, outdataDouble},
			{"json_bool", `{"value": true}`, outdataBoolean},
			{"json_string", `{"value": "x"}`, outdataString},
			{"go_int", map[string]any{"value": int(5)}, outdataInt32},
			{"go_int32", map[string]any{"value": int32(5)}, outdataInt32},
			{"go_int64", map[string]any{"value": int64(5)}, outdataInt64},
			{"go_uint", map[string]any{"value": uint(5)}, outdataUInt32},
			{"go_uint32", map[string]any{"value": uint32(5)}, outdataUInt32},
			{"go_uint64", map[string]any{"value": uint64(5)}, outdataUInt64},
			{"go_float32", map[string]any{"value": float32(5.5)}, outdataFloat},
			{"go_float64", map[string]any{"value": float64(5.5)}, outdataDouble},
			{"go_bool", map[string]any{"value": true}, outdataBoolean},
			{"go_string", map[string]any{"value": "x"}, outdataString},
			{"go_time", map[string]any{"value": time.Unix(0, 0)}, outdataString},
		}
		for _, testCase := range inferred {
			var sendError error
			if json, isJSON := testCase.content.(string); isJSON {
				sendError = output.send(tagMessage(outdataLocation, testCase.name), json)
			} else {
				sendError = outdataSendStructured(output, tagMessage(outdataLocation, testCase.name), testCase.content)
			}
			Expect(sendError).NotTo(HaveOccurred(), testCase.name)
		}
		lastBirth := outdataPayloadAt(watcher, dbirthTopic, len(inferred)-1)
		for _, testCase := range inferred {
			Expect(metricNamed(lastBirth, testCase.name)).NotTo(BeNil(), testCase.name)
			Expect(metricNamed(lastBirth, testCase.name).GetDatatype()).To(Equal(testCase.datatype), testCase.name)
		}
	})

	It("keeps the inferred datatype of a metric name for every device", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(tagMessage(outdataLocation, "shared"), `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage("plant.line2", "shared"), `{"value": 2.5}`)).To(Succeed())
		lineTwoBirth := outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", "plant:line2"), 0)
		lineTwoData := outdataPayloadAt(watcher, settings.deviceTopic("DDATA", "plant:line2"), 0)
		Expect(metricNamed(lineTwoBirth, "shared").GetDatatype()).To(Equal(outdataInt64))
		Expect(lineTwoData.Metrics[0].GetDatatype()).To(Equal(outdataInt64))
	})
})

// Sparkplug 2.2 p.47 §15.1.2, p.58 §16.1, p.59 §16.2; 3.0 topics-nbirth-metrics, topics-dbirth-metrics, operational-behavior-data-publish-nbirth-values and 1 more. Differs from 2.2 and 3.0.
var _ = Describe("OUT-VAL-02: values the output cannot encode", Label(specificationLabel), func() {
	type encodingCase struct {
		config    outdataMetricConfig
		json      string
		encodable bool
	}
	cases := []encodingCase{
		{outdataMetricConfig{"int8_integer", 10, "int8", "f10"}, `3`, true},
		{outdataMetricConfig{"int32_integer", 11, "int32", "f11"}, `7`, true},
		{outdataMetricConfig{"int32_negative", 12, "int32", "f12"}, `-5`, false},
		{outdataMetricConfig{"int32_fraction", 13, "int32", "f13"}, `2.5`, false},
		{outdataMetricConfig{"int64_negative", 14, "int64", "f14"}, `-1`, false},
		{outdataMetricConfig{"int64_exponent", 15, "int64", "f15"}, `1e3`, false},
		{outdataMetricConfig{"int64_beyond_range", 16, "int64", "f16"}, `9223372036854775808`, false},
		{outdataMetricConfig{"uint8_integer", 17, "uint8", "f17"}, `5`, false},
		{outdataMetricConfig{"uint16_integer", 18, "uint16", "f18"}, `5`, false},
		{outdataMetricConfig{"uint32_integer", 19, "uint32", "f19"}, `5`, false},
		{outdataMetricConfig{"uint64_integer", 20, "uint64", "f20"}, `5`, false},
		{outdataMetricConfig{"float_number", 21, "float", "f21"}, `1.5`, true},
		{outdataMetricConfig{"double_number", 22, "double", "f22"}, `12.5`, true},
		{outdataMetricConfig{"double_from_string", 23, "double", "f23"}, `"12.5"`, false},
		{outdataMetricConfig{"double_from_bool", 24, "double", "f24"}, `true`, false},
		{outdataMetricConfig{"boolean_from_number", 25, "boolean", "f25"}, `1`, false},
		{outdataMetricConfig{"boolean_from_string", 26, "boolean", "f26"}, `"true"`, true},
		{outdataMetricConfig{"unknown_type", 27, "decimal", "f27"}, `5`, false},
		{outdataMetricConfig{"double_null", 28, "double", "f28"}, `null`, false},
		{outdataMetricConfig{"string_null", 29, "string", "f29"}, `null`, true},
		{outdataMetricConfig{"string_number", 30, "string", "f30"}, `42`, true},
	}

	expectEncoding := func(payload *sparkplugb.Payload, where string) {
		for _, testCase := range cases {
			metric := metricNamed(payload, testCase.config.name)
			if metric == nil {
				metric = outdataMetricWithAlias(payload, uint64(testCase.config.alias))
			}
			Expect(metric).NotTo(BeNil(), testCase.config.name+" in "+where)
			if testCase.encodable {
				Expect(metric.GetValue()).NotTo(BeNil(), testCase.config.name+" in "+where)
				continue
			}
			Expect(outdataHasNoValue(metric)).To(BeTrue(), testCase.config.name+" in "+where+": "+metric.String())
		}
	}

	It("publishes configured metrics without a value and without is_null in DATA and in the NBIRTH", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		var configs []outdataMetricConfig
		var fields []string
		for _, testCase := range cases {
			configs = append(configs, testCase.config)
			fields = append(fields, fmt.Sprintf("%q: %s", testCase.config.valueFrom, testCase.json))
		}
		settings.topLevel = outdataMetricsYAML(configs...)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)
		outdataWaitForNCMDSubscription(output, 1)

		Expect(output.send(nil, "{"+strings.Join(fields, ", ")+"}")).To(Succeed())
		ndata := outdataPayloadAt(watcher, settings.topic("NDATA"), 0)
		Expect(ndata.Metrics).To(HaveLen(len(cases)))
		expectEncoding(ndata, "NDATA")
		Expect(outdataMetricWithAlias(ndata, 29).GetStringValue()).To(Equal("<nil>"))
		Expect(outdataMetricWithAlias(ndata, 27).GetDatatype()).To(Equal(outdataDouble))

		outdataRequestRebirth(settings)
		nbirth := outdataPayloadAt(watcher, settings.topic("NBIRTH"), 1)
		expectEncoding(nbirth, "NBIRTH")
		Expect(metricNamed(nbirth, "string_null").GetStringValue()).To(Equal("<nil>"))
	})

	It("publishes a dynamic metric without a value in the DBIRTH and DDATA when its value does not fit the datatype", func() {
		settings := newOutputSettings("tcp://" + brokerAddress())
		dbirthTopic := settings.deviceTopic("DBIRTH", outdataDevice)
		ddataTopic := settings.deviceTopic("DDATA", outdataDevice)
		watcher := outdataGroupObserver(settings)
		output := startOutput(settings.yaml())
		watcher.waitForTopic(settings.topic("NBIRTH"), 1)

		Expect(output.send(tagMessage(outdataLocation, "negative"), `{"value": -3}`)).To(Succeed())
		negativeBirth := metricNamed(outdataPayloadAt(watcher, dbirthTopic, 0), "negative")
		Expect(negativeBirth.GetDatatype()).To(Equal(outdataInt64))
		Expect(outdataHasNoValue(negativeBirth)).To(BeTrue(), negativeBirth.String())
		Expect(outdataHasNoValue(outdataPayloadAt(watcher, ddataTopic, 0).Metrics[0])).To(BeTrue())

		Expect(output.send(tagMessage(outdataLocation, "integer_first"), `{"value": 20}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "integer_first"), `{"value": 20.5}`)).To(Succeed())
		withValue := outdataPayloadAt(watcher, ddataTopic, 1).Metrics[0]
		Expect(withValue.GetLongValue()).To(Equal(uint64(20)))
		withoutValue := outdataPayloadAt(watcher, ddataTopic, 2).Metrics[0]
		Expect(withoutValue.GetDatatype()).To(Equal(outdataInt64))
		Expect(outdataHasNoValue(withoutValue)).To(BeTrue(), withoutValue.String())
	})
})

// Sparkplug 2.2 p.46 §15.1.1, p.47 §15.1.2; 3.0 no tck-id. Same as 2.2 and 3.0.
var _ = Describe("OUT-VAL-03: timestamps are UTC milliseconds since the Unix epoch", Label(specificationLabel), func() {
	It("sets payload and metric timestamps of births, DATA and the NDEATH within the wall-clock milliseconds of the publish", func() {
		// in UTC a timestamp built from local wall-clock fields would be correct, so the spec needs a non-UTC zone
		_, localOffset := time.Now().Zone()
		Expect(localOffset).NotTo(BeZero(), "could not set the test up: TZ must be a non-UTC zone, run through make test-sparkplug-specification")
		settings := newOutputSettings("tcp://" + brokerAddress())
		settings.topLevel = outdataMetricsYAML(outdataMetricConfig{"setpoint", 10, "int64", "value"})
		watcher := outdataGroupObserver(settings)
		beforeConnect := time.Now().UTC().UnixMilli()
		output := startOutput(settings.yaml())
		nbirth := outdataPayloadAt(watcher, settings.topic("NBIRTH"), 0)
		afterConnect := time.Now().UTC().UnixMilli()
		outdataExpectBetween(nbirth.GetTimestamp(), beforeConnect, afterConnect, "NBIRTH payload")
		outdataExpectBetween(metricNamed(nbirth, "setpoint").GetTimestamp(), beforeConnect, afterConnect, "NBIRTH metric")

		beforeSend := time.Now().UTC().UnixMilli()
		Expect(output.send(nil, `{"value": 1}`)).To(Succeed())
		Expect(output.send(tagMessage(outdataLocation, "temperature"), `{"value": 2}`)).To(Succeed())
		ndata := outdataPayloadAt(watcher, settings.topic("NDATA"), 0)
		dbirth := outdataPayloadAt(watcher, settings.deviceTopic("DBIRTH", outdataDevice), 0)
		ddata := outdataPayloadAt(watcher, settings.deviceTopic("DDATA", outdataDevice), 0)
		afterSend := time.Now().UTC().UnixMilli()
		for description, payload := range map[string]*sparkplugb.Payload{"NDATA": ndata, "DBIRTH": dbirth, "DDATA": ddata} {
			outdataExpectBetween(payload.GetTimestamp(), beforeSend, afterSend, description+" payload")
			Expect(payload.Metrics).NotTo(BeEmpty(), description)
			for _, metric := range payload.Metrics {
				outdataExpectBetween(metric.GetTimestamp(), beforeSend, afterSend, description+" metric")
			}
		}

		beforeStop := time.Now().UTC().UnixMilli()
		output.stop()
		ndeath := outdataPayloadAt(watcher, settings.topic("NDEATH"), 0)
		outdataExpectBetween(ndeath.GetTimestamp(), beforeStop, time.Now().UTC().UnixMilli(), "NDEATH payload")
	})
})
