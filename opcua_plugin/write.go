// Copyright 2025 UMH Systems GmbH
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

package opcua_plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gopcua/opcua/ua"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// OPCUAOutput represents an OPC UA output plugin
type OPCUAOutput struct {
	*OPCUAConnection // Embed the shared connection configuration

	// Output-specific fields
	NodeMappings []NodeMapping

	// The read-back, from the handshake block's read-back fields
	ReadbackEnabled      bool
	ReadbackTimeoutMs    int
	MaxWriteAttempts     int
	TimeBetweenRetriesMs int

	// handshakeEngine runs the programmable handshake (handshake.script and
	// its blocks) when the config sets a script. It is nil on the read-back
	// path, which the fields above configure.
	handshakeEngine *handshake.Engine[address]

	// closed is set by Close. Connect and Write refuse once it is set, so a
	// Write after Close cannot reconnect and leave a session nothing closes.
	closed atomic.Bool
}

// errOutputClosed refuses a Connect or Write after Close. It is not
// service.ErrNotConnected, which would make Benthos call Connect again.
var errOutputClosed = errors.New("the OPC UA output is closed")

// NodeMapping defines how to map message fields to OPC UA nodes
type NodeMapping struct {
	NodeID    *service.InterpolatedString `json:"nodeId"`
	ValueFrom string                      `json:"valueFrom"`
	DataType  *service.InterpolatedString `json:"dataType"`
}

// The read-back's defaults, for a config that omits a field.
const (
	defaultReadbackEnabled      = true
	defaultReadbackTimeoutMs    = 2000
	defaultMaxWriteAttempts     = 1
	defaultTimeBetweenRetriesMs = 1000
)

// opcuaOutputConfig creates and returns a configuration spec for the OPC UA output
func opcuaOutputConfig() *service.ConfigSpec {
	return OPCUAConnectionConfigSpec.
		Summary("OPC UA output plugin").
		Description("The OPC UA output plugin writes data to an OPC UA server and confirms each write, by reading it back or by running the machine's own handshake script.").
		Field(service.NewObjectListField("nodeMappings",
			service.NewInterpolatedStringField("nodeId").
				Description("The OPC UA node ID to write to. Supports dynamic values through interpolation.").
				Example("ns=2;s=MyVariable").
				Example("ns=2;s=${! json(\"nodeId\") }"),
			service.NewStringField("valueFrom").
				Description("The field in the input message to get the value from.").
				Example("value"),
			service.NewInterpolatedStringField("dataType").
				Description("The OPC UA data type for the value. Supports dynamic values through interpolation.").
				Example("Int32").
				Example("${! json(\"dataType\") }")).
			Description("List of node mappings defining which message fields to write to which OPC UA nodes. Optional only for the programmable handshake, whose script performs the writes.").
			Optional()).
		Field(service.NewObjectField("handshake", append(readbackConfigFields(), handshake.ConfigFields("opcua")...)...).
			Description("How the output confirms that the machine took a write. By default it reads each node back and compares the value (enabled, readbackTimeoutMs, maxWriteAttempts, timeBetweenRetriesMs). Set script to run the machine's own handshake instead: the script performs the writes, and the read-back fields are ignored.").
			// The same refusals the constructor enforces, caught at lint
			// time. The rule sees only what the user wrote.
			LintRule(handshakeBlockLint).
			Optional()).
		// nodeMappings sits outside the handshake block, so the block's rule
		// cannot see it; this rule runs on the whole output config instead.
		LintRule(outputConflictLint)
}

// The read-back fields and the programmable fields, both in the handshake
// block. A script turns the read-back off, so the read-back fields are
// ignored when one is set.
// programmableHandshakeFields are the names handshake.ConfigFields declares;
// TestProgrammableHandshakeFields_MatchTheDeclaredFields keeps the two lists
// equal.
var (
	readbackFields              = []string{"enabled", "readbackTimeoutMs", "maxWriteAttempts", "timeBetweenRetriesMs"}
	programmableHandshakeFields = []string{scriptField, "onSuccess", "onError", "maxScriptRuntimeMs", "maxOnSuccessRuntimeMs", "maxOnErrorRuntimeMs"}
)

// scriptField is the programmable handshake's script. Setting it switches
// the output from the read-back to the programmable handshake.
const scriptField = "script"

// readbackConfigFields declares the read-back's fields. They declare no
// Default, so the output can tell a field the user wrote from one it fills
// in; the constructor supplies the defaults.
func readbackConfigFields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewBoolField("enabled").
			Description(fmt.Sprintf("Whether to read each node back after writing and compare the value. Default: %t. Ignored when script is set.", defaultReadbackEnabled)).
			Optional(),
		service.NewIntField("readbackTimeoutMs").
			Description(fmt.Sprintf("How long to wait for the server to show the written value, in milliseconds. Default: %d. Ignored when script is set.", defaultReadbackTimeoutMs)).
			Optional(),
		service.NewIntField("maxWriteAttempts").
			Description(fmt.Sprintf("How many times to write if the write or its read-back fails. Default: %d. Ignored when script is set.", defaultMaxWriteAttempts)).
			Optional(),
		service.NewIntField("timeBetweenRetriesMs").
			Description(fmt.Sprintf("The delay between two write attempts, in milliseconds. Default: %d. Ignored when script is set.", defaultTimeBetweenRetriesMs)).
			Optional(),
	}
}

// The config refusals that both the lint rules and newOPCUAOutput report, as
// format strings. newOPCUAOutput formats them with fmt.Errorf; the lint rules
// embed each as a Bloblang string literal and call its .format method, which
// formats with Go's fmt verbs too. So the two texts cannot drift.

// noScriptFormat refuses a handshake block that sets a programmable field,
// its argument, but no script.
const noScriptFormat = "the handshake block sets the programmable field %s but no script: " +
	"the script is the handshake, and the block cannot run without one"

// nodeMappingsWithHandshakeFormat refuses nodeMappings next to a programmable
// handshake field, its argument.
const nodeMappingsWithHandshakeFormat = "nodeMappings cannot be combined with the programmable handshake field %s: " +
	"the handshake script performs the writes, so remove nodeMappings or the programmable handshake fields"

// noWritesMessage refuses a config that sets neither nodeMappings nor a
// programmable handshake. It has no arguments, so it is a plain message.
const noWritesMessage = "nothing would be written: set at least one node mapping in nodeMappings, " +
	"or a handshake script that performs the writes"

// bloblangList renders names as a Bloblang array literal.
func bloblangList(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = strconv.Quote(name)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// handshakeBlockLint refuses a handshake block that sets a programmable
// field without the script, wherever the config is linted. The upper-case
// words are Go values, replaced by Bloblang literals before the rule is
// compiled.
var handshakeBlockLint = strings.NewReplacer(
	"PROGRAMMABLE_FIELDS", bloblangList(programmableHandshakeFields),
	"SCRIPT_FIELD", strconv.Quote(scriptField),
	"NO_SCRIPT_FORMAT", strconv.Quote(noScriptFormat),
).Replace(`let obj = if this.type() == "object" { this } else { {} }
let keys = $obj.keys()
let programmable = PROGRAMMABLE_FIELDS.filter(f -> $keys.contains(f))
root = if $programmable.length() > 0 && !$keys.contains(SCRIPT_FIELD) {
	NO_SCRIPT_FORMAT.format($programmable.index(0))
} else {
	deleted()
}`)

// outputConflictLint refuses a config that sets nodeMappings together with
// a programmable handshake field, because the script performs the writes,
// and a config that sets neither, because then nothing is written. It counts
// only a non-empty nodeMappings list, as the constructor does. The
// upper-case words are replaced as in handshakeBlockLint.
var outputConflictLint = strings.NewReplacer(
	"PROGRAMMABLE_FIELDS", bloblangList(programmableHandshakeFields),
	"NODE_MAPPINGS_FORMAT", strconv.Quote(nodeMappingsWithHandshakeFormat),
	"NO_WRITES_MESSAGE", strconv.Quote(noWritesMessage),
).Replace(`let obj = if this.type() == "object" { this } else { {} }
let mappings = if $obj.nodeMappings.type() == "array" { $obj.nodeMappings.length() } else { 0 }
let programmable = PROGRAMMABLE_FIELDS.filter(f -> $obj.exists("handshake." + f))
root = if $mappings > 0 && $programmable.length() > 0 {
	NODE_MAPPINGS_FORMAT.format($programmable.index(0))
} else if $mappings == 0 && $programmable.length() == 0 {
	NO_WRITES_MESSAGE
} else {
	deleted()
}`)

// firstFieldPresent returns the first of fields the config sets explicitly.
func firstFieldPresent(conf *service.ParsedConfig, fields []string) string {
	if present := fieldsPresent(conf, fields); len(present) > 0 {
		return present[0]
	}
	return ""
}

// fieldsPresent returns the fields the config sets explicitly, in order.
func fieldsPresent(conf *service.ParsedConfig, fields []string) []string {
	var present []string
	for _, f := range fields {
		if conf.Contains(f) {
			present = append(present, f)
		}
	}
	return present
}

// newOPCUAOutput creates a new OPC UA output based on the provided configuration
func newOPCUAOutput(conf *service.ParsedConfig, mgr *service.Resources) (*OPCUAOutput, error) {
	conn, err := ParseConnectionConfig(conf, mgr)
	if err != nil {
		return nil, err
	}

	handshakeConf := conf.Namespace("handshake")
	programmableField := firstFieldPresent(handshakeConf, programmableHandshakeFields)
	if programmableField != "" && !handshakeConf.Contains(scriptField) {
		return nil, fmt.Errorf(noScriptFormat, programmableField)
	}

	output := &OPCUAOutput{OPCUAConnection: conn}
	if output.NodeMappings, err = parseNodeMappings(conf, programmableField); err != nil {
		return nil, err
	}

	if programmableField != "" {
		if output.handshakeEngine, err = buildHandshakeEngine(handshakeConf, conn); err != nil {
			return nil, err
		}
		// A script turns the read-back off. Its fields are ignored rather
		// than refused, so a config that carried them before the script was
		// added keeps starting; the warning says they have no effect.
		if ignored := fieldsPresent(handshakeConf, readbackFields); len(ignored) > 0 {
			mgr.Logger().Warnf("handshake.script is set, so the read-back is off and these fields are ignored: %s",
				"handshake."+strings.Join(ignored, ", handshake."))
		}
		return output, nil
	}
	if err = output.parseReadback(handshakeConf); err != nil {
		return nil, err
	}
	return output, nil
}

// parseNodeMappings reads nodeMappings: required on the read-back path and
// refused on the programmable one, because there the script performs the
// writes. programmableField is the first handshake field the config sets.
func parseNodeMappings(conf *service.ParsedConfig, programmableField string) ([]NodeMapping, error) {
	var mappingConfs []*service.ParsedConfig
	if conf.Contains("nodeMappings") {
		var err error
		if mappingConfs, err = conf.FieldObjectList("nodeMappings"); err != nil {
			return nil, err
		}
	}
	switch {
	case programmableField != "" && len(mappingConfs) > 0:
		return nil, fmt.Errorf(nodeMappingsWithHandshakeFormat, programmableField)
	case programmableField == "" && len(mappingConfs) == 0:
		return nil, errors.New(noWritesMessage)
	}

	var mappings []NodeMapping
	for i, mappingConf := range mappingConfs {
		mapping, err := parseNodeMapping(i, mappingConf)
		if err != nil {
			return nil, err
		}
		mappings = append(mappings, mapping)
	}
	return mappings, nil
}

// parseNodeMapping reads node mapping i. A static nodeId and dataType are
// checked here; interpolated ones are checked per message in Write.
func parseNodeMapping(i int, conf *service.ParsedConfig) (NodeMapping, error) {
	nodeID, err := conf.FieldInterpolatedString("nodeId")
	if err != nil {
		return NodeMapping{}, fmt.Errorf("nodeId is required in node mapping %d: %w", i, err)
	}
	if err = checkStaticNodeID(i, nodeID); err != nil {
		return NodeMapping{}, err
	}

	valueFrom, err := conf.FieldString("valueFrom")
	if err != nil {
		return NodeMapping{}, fmt.Errorf("valueFrom is required in node mapping %d: %w", i, err)
	}
	if valueFrom == "" {
		return NodeMapping{}, fmt.Errorf("valueFrom in node mapping %d is empty: set the top-level message field to read the value from, such as value: a dot in the name is part of the key, not a path", i)
	}

	dataType, err := conf.FieldInterpolatedString("dataType")
	if err != nil {
		return NodeMapping{}, fmt.Errorf("dataType is required in node mapping %d: %w", i, err)
	}
	if err = checkStaticDataType(i, dataType); err != nil {
		return NodeMapping{}, err
	}

	return NodeMapping{NodeID: nodeID, ValueFrom: valueFrom, DataType: dataType}, nil
}

// checkStaticNodeID refuses a static nodeId in node mapping i that is not a
// node id.
func checkStaticNodeID(i int, nodeID *service.InterpolatedString) error {
	static, ok := nodeID.Static()
	if !ok || static == "" {
		return nil
	}
	if _, err := ua.ParseNodeID(static); err != nil {
		return fmt.Errorf("invalid nodeId %s in node mapping %d, expected a node id such as ns=2;s=MyVariable, i=85 or ns=3;i=1000: %w", static, i, err)
	}
	return nil
}

// checkStaticDataType refuses a static dataType in node mapping i that the
// output cannot convert to.
func checkStaticDataType(i int, dataType *service.InterpolatedString) error {
	static, ok := dataType.Static()
	if !ok || static == "" || isSupportedDataType(static) {
		return nil
	}
	return fmt.Errorf("unsupported dataType %q in node mapping %d: supported types are %s",
		static, i, strings.Join(supportedDataTypeNames(), ", "))
}

// buildHandshakeEngine builds the programmable handshake. Everything that
// cannot run is refused here, at config time: the engine compiles all three
// blocks and checks the literal waits against the deadline.
func buildHandshakeEngine(handshakeConf *service.ParsedConfig, conn *OPCUAConnection) (*handshake.Engine[address], error) {
	cfg, err := handshake.ParseConfig(handshakeConf)
	if err != nil {
		return nil, err
	}
	engine, err := handshake.New(cfg, newBinding(conn))
	if err != nil {
		return nil, fmt.Errorf("the handshake block cannot run: %w", err)
	}
	return engine, nil
}

// parseReadback reads the read-back's fields from the handshake block, with
// their defaults for the ones the config omits, and refuses numbers that
// cannot work.
func (o *OPCUAOutput) parseReadback(readbackConf *service.ParsedConfig) error {
	var err error
	if o.ReadbackEnabled, err = optionalField(readbackConf, "enabled", defaultReadbackEnabled, (*service.ParsedConfig).FieldBool); err != nil {
		return err
	}
	if o.ReadbackTimeoutMs, err = optionalField(readbackConf, "readbackTimeoutMs", defaultReadbackTimeoutMs, (*service.ParsedConfig).FieldInt); err != nil {
		return err
	}
	if o.MaxWriteAttempts, err = optionalField(readbackConf, "maxWriteAttempts", defaultMaxWriteAttempts, (*service.ParsedConfig).FieldInt); err != nil {
		return err
	}
	if o.TimeBetweenRetriesMs, err = optionalField(readbackConf, "timeBetweenRetriesMs", defaultTimeBetweenRetriesMs, (*service.ParsedConfig).FieldInt); err != nil {
		return err
	}

	// verifyWrite builds its context with exactly this timeout, so a zero
	// one fails every read-back and the message is retried forever. The
	// timeout is read only when the read-back is enabled, so a disabled one
	// accepts any value.
	if o.ReadbackEnabled {
		if o.ReadbackTimeoutMs < 1 {
			return fmt.Errorf("handshake.readbackTimeoutMs is %d: it must be at least 1, or the read-back "+
				"times out before it starts and no message is ever confirmed", o.ReadbackTimeoutMs)
		}
		if err = checkReadbackMillis("handshake.readbackTimeoutMs", o.ReadbackTimeoutMs); err != nil {
			return err
		}
	}
	// Write's retry loop runs MaxWriteAttempts times, so below 1 it writes
	// nothing and reports every message delivered.
	if o.MaxWriteAttempts < 1 {
		return fmt.Errorf("handshake.maxWriteAttempts is %d: it must be at least 1, or nothing is ever written "+
			"and every message is reported as delivered", o.MaxWriteAttempts)
	}
	// The delay is waited only between two attempts, so with a single attempt
	// it is never read and, like a disabled read-back's timeout, not checked.
	if o.MaxWriteAttempts == 1 {
		return nil
	}
	if o.TimeBetweenRetriesMs < 0 {
		return fmt.Errorf("handshake.timeBetweenRetriesMs is %d: a delay cannot be negative", o.TimeBetweenRetriesMs)
	}
	return checkReadbackMillis("handshake.timeBetweenRetriesMs", o.TimeBetweenRetriesMs)
}

// maxReadbackMillis is the longest read-back timeout or retry delay, one
// hour.
const maxReadbackMillis = 3_600_000

// checkReadbackMillis refuses a read-back millisecond value above one hour.
// It names field as the user wrote it, and checks only the upper bound.
func checkReadbackMillis(field string, ms int) error {
	if ms > maxReadbackMillis {
		return fmt.Errorf("%s is %d: at most %d (one hour) is allowed; check the units, this is milliseconds",
			field, ms, maxReadbackMillis)
	}
	return nil
}

// optionalField reads the field name of conf with read, a ParsedConfig getter
// such as (*service.ParsedConfig).FieldInt, or returns def when conf omits it.
func optionalField[T any](conf *service.ParsedConfig, name string, def T, read func(*service.ParsedConfig, ...string) (T, error)) (T, error) {
	if !conf.Contains(name) {
		return def, nil
	}
	return read(conf, name)
}

// Connect establishes a connection to the OPC UA server
func (o *OPCUAOutput) Connect(ctx context.Context) error {
	if o.closed.Load() {
		return errOutputClosed
	}
	if o.Client != nil {
		return nil
	}

	o.Log.Infof("Connecting to OPC UA server at %s", o.Endpoint)
	return o.connect(ctx)
}

// Close releases the programmable handshake engine, then the connection. On
// the read-back path there is no engine and this is the connection's own
// Close.
func (o *OPCUAOutput) Close(ctx context.Context) error {
	o.closed.Store(true)
	if o.handshakeEngine != nil {
		if err := o.handshakeEngine.Close(); err != nil {
			o.Log.Warnf("closing the handshake engine: %v", err)
		}
	}
	return o.OPCUAConnection.Close(ctx)
}

// Write writes a message to the OPC UA server
func (o *OPCUAOutput) Write(ctx context.Context, msg *service.Message) error {
	// After Close, a Write is refused before it can reconnect.
	if o.closed.Load() {
		return errOutputClosed
	}
	// Establish connection if not connected
	if o.Client == nil {
		if err := o.Connect(ctx); err != nil {
			return err
		}
	}

	// The programmable handshake runs the message's procedure against the
	// machine; the read-back path, below, writes the node mappings.
	if o.handshakeEngine != nil {
		return o.runHandshake(ctx, msg)
	}

	// Get message content as structured data
	content, err := msg.AsStructured()
	if err != nil {
		return fmt.Errorf("error getting message content: %w", err)
	}

	// Extract values and resolve node IDs from message
	type nodeWrite struct {
		nodeID   string
		value    interface{}
		dataType string
	}
	var writes []nodeWrite

	for i, mapping := range o.NodeMappings {
		// Resolve the interpolated node ID
		nodeID, err := mapping.NodeID.TryString(msg)
		if err != nil {
			return fmt.Errorf("failed to resolve nodeId: %w", err)
		}
		if nodeID == "" || nodeID == "null" {
			return fmt.Errorf("nodeId resolved to empty or null value")
		}

		// Resolve the interpolated data type
		dataType, err := mapping.DataType.TryString(msg)
		if err != nil {
			return fmt.Errorf("failed to resolve dataType: %w", err)
		}
		if dataType == "" || dataType == "null" {
			return fmt.Errorf("dataType resolved to empty or null value")
		}

		if !isSupportedDataType(dataType) {
			return fmt.Errorf("unsupported dataType %q in node mapping %d: supported types are %s",
				dataType, i, strings.Join(supportedDataTypeNames(), ", "))
		}

		// Try to get the value from the structured content
		contentMap, ok := content.(map[string]interface{})
		if !ok {
			return fmt.Errorf("message content is not a map")
		}
		val, exists := contentMap[mapping.ValueFrom]
		if !exists {
			return fmt.Errorf("field %s not found in message", mapping.ValueFrom)
		}
		writes = append(writes, nodeWrite{
			nodeID:   nodeID,
			value:    val,
			dataType: dataType,
		})
	}

	// Write values to OPC UA nodes
	for _, write := range writes {
		// Parse the node ID
		nodeID, err := ua.ParseNodeID(write.nodeID)
		if err != nil {
			return fmt.Errorf("invalid node ID %s: %w", write.nodeID, err)
		}

		// Convert value to OPC UA variant
		variant, err := o.convertToVariant(write.value, write.dataType)
		if err != nil {
			return fmt.Errorf("error converting value for node %s: %w", write.nodeID, err)
		}

		// Prepare write request
		req := &ua.WriteRequest{
			NodesToWrite: []*ua.WriteValue{
				{
					NodeID:      nodeID,
					AttributeID: ua.AttributeIDValue,
					Value: &ua.DataValue{
						Value:        variant,
						EncodingMask: ua.DataValueValue,
					},
				},
			},
		}

		// Implement retry logic
		var writeErr error
		for attempt := 1; attempt <= o.MaxWriteAttempts; attempt++ {
			// Write the value
			resp, err := o.Client.Write(ctx, req)
			if err != nil {
				writeErr = fmt.Errorf("error writing to node %s (attempt %d/%d): %w",
					write.nodeID, attempt, o.MaxWriteAttempts, err)
				o.Log.Warnf("%v", writeErr)
				if attempt < o.MaxWriteAttempts {
					select {
					case <-time.After(time.Duration(o.TimeBetweenRetriesMs) * time.Millisecond):
					case <-ctx.Done():
						return ctx.Err()
					}
					continue
				}
				return writeErr
			}

			if len(resp.Results) == 0 {
				writeErr = fmt.Errorf("no results for node %s (attempt %d/%d)",
					write.nodeID, attempt, o.MaxWriteAttempts)
				o.Log.Warnf("%v", writeErr)
				if attempt < o.MaxWriteAttempts {
					select {
					case <-time.After(time.Duration(o.TimeBetweenRetriesMs) * time.Millisecond):
					case <-ctx.Done():
						return ctx.Err()
					}
					continue
				}
				return writeErr
			}

			if resp.Results[0] != ua.StatusOK {
				writeErr = fmt.Errorf("write failed for node %s with status %w (attempt %d/%d)",
					write.nodeID, resp.Results[0], attempt, o.MaxWriteAttempts)
				o.Log.Warnf("%v", writeErr)
				if attempt < o.MaxWriteAttempts {
					select {
					case <-time.After(time.Duration(o.TimeBetweenRetriesMs) * time.Millisecond):
					case <-ctx.Done():
						return ctx.Err()
					}
					continue
				}
				return writeErr
			}

			// If the read-back is enabled, verify the write
			if o.ReadbackEnabled {
				if err := o.verifyWrite(ctx, nodeID, variant); err != nil {
					writeErr = fmt.Errorf("read-back verification failed for node %s (attempt %d/%d): %w",
						write.nodeID, attempt, o.MaxWriteAttempts, err)
					o.Log.Warnf("%v", writeErr)
					if attempt < o.MaxWriteAttempts {
						select {
						case <-time.After(time.Duration(o.TimeBetweenRetriesMs) * time.Millisecond):
						case <-ctx.Done():
							return ctx.Err()
						}
						continue
					}
					return writeErr
				}
			}

			// If we get here, the write was successful
			if attempt > 1 {
				o.Log.Infof("Successfully wrote to node %s after %d attempts", write.nodeID, attempt)
			}
			writeErr = nil
			break
		}

		if writeErr != nil {
			return writeErr
		}
	}

	return nil
}

// errOutputStopping is the cause a handshake run is cancelled with when the
// caller's context ends, which is how the output learns it is stopping.
var errOutputStopping = errors.New("the output is stopping")

// runHandshake runs one message through the configured handshake script.
// The output never retries a handshake itself: a run that did not deliver is
// handed back as a *outcomeError, whose text carries the class, and
// the flow decides what to do with it. A delivered run adds the script's
// result to the message's sync-response store, for a caller that reads one.
func (o *OPCUAOutput) runHandshake(ctx context.Context, msg *service.Message) error {
	content, err := msg.AsStructured()
	if err != nil {
		return &outcomeError{
			Outcome: handshake.Persistent,
			Err:     fmt.Errorf("the message is not JSON, so the script cannot see it: %w", err),
		}
	}
	obj, ok := content.(map[string]any)
	if !ok {
		return &outcomeError{
			Outcome: handshake.Persistent,
			Err:     fmt.Errorf("the message is %T, not a JSON object, so the script cannot see it", content),
		}
	}

	// The engine runs on a context that only a stop cancels, and the stop
	// cancels it with context.Canceled, whether the caller's context was
	// canceled or ran out of time. The script's own deadline ends a run with
	// context.DeadlineExceeded, so the two cannot be mistaken for each other,
	// however late during onError the stop comes. A context that is already
	// done is cancelled here, before the run, so no operation slips out
	// before the AfterFunc fires.
	runCtx, cancelRun := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelRun(nil)
	if ctx.Err() != nil {
		cancelRun(errOutputStopping)
	}
	stopRun := context.AfterFunc(ctx, func() { cancelRun(errOutputStopping) })
	defer stopRun()

	result := o.handshakeEngine.Run(runCtx, obj)
	// A run that raced Close found the engine closed and touched nothing.
	if errors.Is(result.Err, handshake.ErrClosed) {
		return errOutputClosed
	}
	// A run cut short because the pipeline is stopping says nothing about the
	// message: the engine reports it like its own deadline, as persistent, but
	// the message is handed back without a class so it is not parked. Only a
	// run the stop interrupted counts, which its error shows by wrapping
	// context.Canceled: a script that ended persistent on its own, by its
	// deadline or its own verdict, stays persistent even if the stop came
	// while onError ran. A cleanup that did not finish is the other
	// exception: onError runs on its own clock, so its failure is real, the
	// machine's state is unknown, and the message must not be run again as if
	// nothing happened.
	interrupted := errors.Is(context.Cause(runCtx), errOutputStopping) && errors.Is(result.Err, context.Canceled)
	if interrupted && result.Outcome != handshake.Delivered && result.CleanupErr == nil {
		return fmt.Errorf("handshake interrupted because the output is stopping: %w", result.Err)
	}
	if result.Outcome != handshake.Delivered {
		logPanicStack(o.Log, result.Err)
		return &outcomeError{Outcome: result.Outcome, Err: result.Err, CleanupErr: result.CleanupErr}
	}
	// The machine has the write request and acted on it. A cleanup that did
	// not finish does not change that; the flow is told, not asked to run the
	// message again.
	if result.CleanupErr != nil {
		logPanicStack(o.Log, result.CleanupErr)
		o.Log.Warnf("handshake delivered, but onSuccess did not finish: %v", result.CleanupErr)
	}
	// The script's result is the message's answer. A delivered run hands it
	// back through the sync-response store, as a copy of the message: the
	// result as payload, the outcome as metadata, and a cleanup that did not
	// finish named beside it. The copy is made first, so the message the
	// pipeline acknowledges keeps the write request as its payload. The store
	// exists only where the pipeline reads sync responses; without one,
	// AddSyncResponse reports the missing store and the delivery stands.
	resp := msg.Copy()
	resp.SetStructured(result.Data)
	resp.MetaSetMut("handshake_outcome", "delivered")
	if result.CleanupErr != nil {
		resp.MetaSetMut("handshake_cleanup_error", result.CleanupErr.Error())
	}
	_ = resp.AddSyncResponse()
	return nil
}

// logPanicStack logs the Go stack a panic left in a run's error, a bug in
// this bridge's own code rather than a script fault. The run's error is one
// line, for a customer's log; the stack is for whoever debugs the bug, so it
// goes to the log at error level the moment the run reports it.
func logPanicStack(log *service.Logger, err error) {
	if log == nil {
		return
	}
	var bindingPanic *handshake.BindingPanicError
	var scriptPanic *handshake.ScriptPanicError
	switch {
	case errors.As(err, &bindingPanic):
		log.Errorf("%v\n%s", bindingPanic, bindingPanic.Stack)
	case errors.As(err, &scriptPanic):
		log.Errorf("%v\n%s", scriptPanic, scriptPanic.Stack)
	}
}

// convertToVariant converts a value to an OPC UA variant with a specified type
func (o *OPCUAOutput) convertToVariant(val interface{}, dataType string) (*ua.Variant, error) {
	// Handle json.Number first to convert it to a numeric type
	if jsonNum, ok := val.(json.Number); ok {
		// Try float64 first as it's the most flexible
		if floatVal, err := jsonNum.Float64(); err == nil {
			val = floatVal
		} else if intVal, err := jsonNum.Int64(); err == nil {
			// If it's not a float, try int64
			val = intVal
		} else {
			return nil, fmt.Errorf("value %v cannot be converted to a number", val)
		}
	}

	switch dataType {
	case "Boolean":
		// Convert to bool
		var boolVal bool
		switch v := val.(type) {
		case bool:
			boolVal = v
		case int:
			boolVal = v != 0
		case int64:
			boolVal = v != 0
		case float64:
			boolVal = v != 0
		case string:
			var err error
			boolVal, err = strconv.ParseBool(v)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to Boolean: %w", val, err)
			}
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to Boolean", val, val)
		}
		return ua.NewVariant(boolVal)

	case "SByte":
		// Convert to int8
		var int8Val int8
		switch v := val.(type) {
		case int8:
			int8Val = v
		case int:
			if v < -128 || v > 127 {
				return nil, fmt.Errorf("value %v is out of range for SByte", val)
			}
			int8Val = int8(v)
		case int64:
			if v < -128 || v > 127 {
				return nil, fmt.Errorf("value %v is out of range for SByte", val)
			}
			int8Val = int8(v)
		case float64:
			if v < -128 || v > 127 {
				return nil, fmt.Errorf("value %v is out of range for SByte", val)
			}
			int8Val = int8(v)
		case string:
			intVal, err := strconv.ParseInt(v, 10, 8)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to SByte: %w", val, err)
			}
			int8Val = int8(intVal)
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to SByte", val, val)
		}
		return ua.NewVariant(int8Val)

	case "Byte":
		// Convert to uint8
		var uint8Val uint8
		switch v := val.(type) {
		case uint8:
			uint8Val = v
		case int:
			if v < 0 || v > 255 {
				return nil, fmt.Errorf("value %v is out of range for Byte", val)
			}
			uint8Val = uint8(v)
		case int64:
			if v < 0 || v > 255 {
				return nil, fmt.Errorf("value %v is out of range for Byte", val)
			}
			uint8Val = uint8(v)
		case float64:
			if v < 0 || v > 255 {
				return nil, fmt.Errorf("value %v is out of range for Byte", val)
			}
			uint8Val = uint8(v)
		case string:
			uintVal, err := strconv.ParseUint(v, 10, 8)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to Byte: %w", val, err)
			}
			uint8Val = uint8(uintVal)
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to Byte", val, val)
		}
		return ua.NewVariant(uint8Val)

	case "Int16":
		// Convert to int16
		var int16Val int16
		switch v := val.(type) {
		case int16:
			int16Val = v
		case int:
			if v < -32768 || v > 32767 {
				return nil, fmt.Errorf("value %v is out of range for Int16", val)
			}
			int16Val = int16(v)
		case int64:
			if v < -32768 || v > 32767 {
				return nil, fmt.Errorf("value %v is out of range for Int16", val)
			}
			int16Val = int16(v)
		case float64:
			if v < -32768 || v > 32767 {
				return nil, fmt.Errorf("value %v is out of range for Int16", val)
			}
			int16Val = int16(v)
		case string:
			intVal, err := strconv.ParseInt(v, 10, 16)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to Int16: %w", val, err)
			}
			int16Val = int16(intVal)
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to Int16", val, val)
		}
		return ua.NewVariant(int16Val)

	case "UInt16":
		// Convert to uint16
		var uint16Val uint16
		switch v := val.(type) {
		case uint16:
			uint16Val = v
		case int:
			if v < 0 || v > 65535 {
				return nil, fmt.Errorf("value %v is out of range for UInt16", val)
			}
			uint16Val = uint16(v)
		case int64:
			if v < 0 || v > 65535 {
				return nil, fmt.Errorf("value %v is out of range for UInt16", val)
			}
			uint16Val = uint16(v)
		case float64:
			if v < 0 || v > 65535 {
				return nil, fmt.Errorf("value %v is out of range for UInt16", val)
			}
			uint16Val = uint16(v)
		case string:
			uintVal, err := strconv.ParseUint(v, 10, 16)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to UInt16: %w", val, err)
			}
			uint16Val = uint16(uintVal)
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to UInt16", val, val)
		}
		return ua.NewVariant(uint16Val)

	case "Int32":
		// Convert to int32
		var int32Val int32
		switch v := val.(type) {
		case int32:
			int32Val = v
		case int:
			int32Val = int32(v)
		case int64:
			if v > math.MaxInt32 || v < math.MinInt32 {
				return nil, fmt.Errorf("value %v is out of range for Int32", val)
			}
			int32Val = int32(v)
		case float64:
			if v > math.MaxInt32 || v < math.MinInt32 {
				return nil, fmt.Errorf("value %v is out of range for Int32", val)
			}
			int32Val = int32(v)
		case string:
			intVal, err := strconv.ParseInt(v, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to Int32: %w", val, err)
			}
			int32Val = int32(intVal)
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to Int32", val, val)
		}
		return ua.NewVariant(int32Val)

	case "UInt32":
		// Convert to uint32
		var uint32Val uint32
		switch v := val.(type) {
		case uint32:
			uint32Val = v
		case int:
			if v < 0 {
				return nil, fmt.Errorf("value %v is out of range for UInt32", val)
			}
			uint32Val = uint32(v)
		case int64:
			if v < 0 || v > math.MaxUint32 {
				return nil, fmt.Errorf("value %v is out of range for UInt32", val)
			}
			uint32Val = uint32(v)
		case float64:
			if v < 0 || v > math.MaxUint32 {
				return nil, fmt.Errorf("value %v is out of range for UInt32", val)
			}
			uint32Val = uint32(v)
		case string:
			uintVal, err := strconv.ParseUint(v, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to UInt32: %w", val, err)
			}
			uint32Val = uint32(uintVal)
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to UInt32", val, val)
		}
		return ua.NewVariant(uint32Val)

	case "Int64":
		// Convert to int64
		var int64Val int64
		switch v := val.(type) {
		case int64:
			int64Val = v
		case int:
			int64Val = int64(v)
		case float64:
			if v > math.MaxInt64 || v < math.MinInt64 {
				return nil, fmt.Errorf("value %v is out of range for Int64", val)
			}
			int64Val = int64(v)
		case string:
			var err error
			int64Val, err = strconv.ParseInt(v, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to Int64: %w", val, err)
			}
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to Int64", val, val)
		}
		return ua.NewVariant(int64Val)

	case "UInt64":
		// Convert to uint64
		var uint64Val uint64
		switch v := val.(type) {
		case uint64:
			uint64Val = v
		case int:
			if v < 0 {
				return nil, fmt.Errorf("value %v is out of range for UInt64", val)
			}
			uint64Val = uint64(v)
		case int64:
			if v < 0 {
				return nil, fmt.Errorf("value %v is out of range for UInt64", val)
			}
			uint64Val = uint64(v)
		case float64:
			if v < 0 || v > math.MaxUint64 {
				return nil, fmt.Errorf("value %v is out of range for UInt64", val)
			}
			uint64Val = uint64(v)
		case string:
			var err error
			uint64Val, err = strconv.ParseUint(v, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to UInt64: %w", val, err)
			}
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to UInt64", val, val)
		}
		return ua.NewVariant(uint64Val)

	case "Float":
		// Convert to float32
		var float32Val float32
		switch v := val.(type) {
		case float32:
			float32Val = v
		case int:
			float32Val = float32(v)
		case int64:
			float32Val = float32(v)
		case float64:
			if v > math.MaxFloat32 || v < -math.MaxFloat32 {
				return nil, fmt.Errorf("value %v is out of range for Float", val)
			}
			float32Val = float32(v)
		case string:
			float64Val, err := strconv.ParseFloat(v, 32)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to Float: %w", val, err)
			}
			float32Val = float32(float64Val)
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to Float", val, val)
		}
		return ua.NewVariant(float32Val)

	case "Double":
		// Convert to float64
		var float64Val float64
		switch v := val.(type) {
		case float64:
			float64Val = v
		case float32:
			float64Val = float64(v)
		case int:
			float64Val = float64(v)
		case int64:
			float64Val = float64(v)
		case string:
			var err error
			float64Val, err = strconv.ParseFloat(v, 64)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to Double: %w", val, err)
			}
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to Double", val, val)
		}
		return ua.NewVariant(float64Val)

	case "String":
		// Convert to string
		var stringVal string
		switch v := val.(type) {
		case string:
			stringVal = v
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, bool:
			stringVal = fmt.Sprintf("%v", v)
		case map[string]interface{}, []interface{}:
			// Handle JSON objects and arrays by converting them to JSON strings
			jsonBytes, err := json.Marshal(v)
			if err != nil {
				return nil, fmt.Errorf("value %v cannot be converted to JSON string: %w", val, err)
			}
			stringVal = string(jsonBytes)
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to String", val, val)
		}
		return ua.NewVariant(stringVal)

	case "DateTime":
		// Convert to time.Time
		var timeVal time.Time
		switch v := val.(type) {
		case time.Time:
			timeVal = v
		case string:
			// Try a few common formats
			formats := []string{
				time.RFC3339,
				time.RFC3339Nano,
				"2006-01-02T15:04:05",
				"2006-01-02 15:04:05",
				"2006-01-02",
			}
			var err error
			var parsed bool
			for _, format := range formats {
				timeVal, err = time.Parse(format, v)
				if err == nil {
					parsed = true
					break
				}
			}
			if !parsed {
				return nil, fmt.Errorf("value %v cannot be converted to DateTime: not a recognized time format", val)
			}
		default:
			return nil, fmt.Errorf("value %v of type %T cannot be converted to DateTime", val, val)
		}
		return ua.NewVariant(timeVal)

	default:
		return nil, fmt.Errorf("unsupported data type: %s", dataType)
	}
}

// verifyWrite verifies that a write was successful by reading back the value
func (o *OPCUAOutput) verifyWrite(ctx context.Context, nodeID *ua.NodeID, expected *ua.Variant) error {
	// Create a timeout context for the read-back
	ctx, cancel := context.WithTimeout(ctx, time.Duration(o.ReadbackTimeoutMs)*time.Millisecond)
	defer cancel()

	// Create read request
	req := &ua.ReadRequest{
		NodesToRead: []*ua.ReadValueID{
			{
				NodeID:      nodeID,
				AttributeID: ua.AttributeIDValue,
			},
		},
	}

	// Read the value
	resp, err := o.Client.Read(ctx, req)
	if err != nil {
		return fmt.Errorf("error reading back value: %w", err)
	}

	if resp.Results[0].Status != ua.StatusOK {
		return fmt.Errorf("read-back failed with status %w", resp.Results[0].Status)
	}

	// Compare the values
	if !variantEqual(resp.Results[0].Value, expected) {
		return fmt.Errorf("read-back value %v does not match written value %v", resp.Results[0].Value, expected)
	}

	return nil
}

// variantEqual compares two OPC UA variants for equality
func variantEqual(v1 *ua.Variant, v2 *ua.Variant) bool {
	// Check if either variant is nil
	if v1 == nil || v2 == nil {
		return v1 == v2
	}

	// Compare types first
	if v1.Type() != v2.Type() {
		return false
	}

	// Compare values
	return v1.Value() == v2.Value()
}

func init() {
	err := service.RegisterOutput(
		"opcua",
		opcuaOutputConfig(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Output, int, error) {
			output, err := newOPCUAOutput(conf, mgr)
			if err != nil {
				return nil, 0, err
			}
			mgr.Logger().Infof("OPC UA output plugin by the United Manufacturing Hub. About us: www.umh.app")
			return output, 1, nil
		})
	if err != nil {
		panic(err)
	}
}
