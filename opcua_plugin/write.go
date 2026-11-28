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
	"fmt"
	"math"
	"strconv"
	"strings"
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

	// Handshake configuration, deprecated shape: the fixed read-back
	HandshakeEnabled     bool
	ReadbackTimeoutMs    int
	MaxWriteAttempts     int
	TimeBetweenRetriesMs int

	// handshakeEngine runs the programmable handshake (handshake.script and
	// its blocks) when the config chose it. It is nil on the deprecated
	// path, which the fields above carry unchanged.
	handshakeEngine *handshake.Engine[Address]

	// handshakeClosed is set by Close. A Write after it is refused rather
	// than falling through to the deprecated path, which has no nodeMappings
	// here and would acknowledge the message without writing anything.
	handshakeClosed bool
}

// NodeMapping defines how to map message fields to OPC UA nodes
type NodeMapping struct {
	NodeID    *service.InterpolatedString `json:"nodeId"`
	ValueFrom string                      `json:"valueFrom"`
	DataType  *service.InterpolatedString `json:"dataType"`
}

// opcuaOutputConfig creates and returns a configuration spec for the OPC UA output
func opcuaOutputConfig() *service.ConfigSpec {
	return OPCUAConnectionConfigSpec.
		Summary("OPC UA output plugin").
		Description("The OPC UA output plugin writes data to an OPC UA server and optionally verifies the write via a read-back handshake.").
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
		Field(service.NewObjectField("handshake", append([]*service.ConfigField{
			// The deprecated read-back. The fields keep their meaning and
			// defaults; a config that sets one of them together with any
			// programmable field is refused at config time.
			service.NewBoolField("enabled").
				Description("Deprecated: whether to enable read-back verification after writing. Configure the programmable handshake (script) instead.").
				Optional().Deprecated(),
			service.NewIntField("readbackTimeoutMs").
				Description("Deprecated: how long to wait for the server to show the updated value. Configure the programmable handshake (script) instead.").
				Optional().Deprecated(),
			service.NewIntField("maxWriteAttempts").
				Description("Deprecated: number of write attempts if the server fails. Configure the programmable handshake (script) instead.").
				Optional().Deprecated(),
			service.NewIntField("timeBetweenRetriesMs").
				Description("Deprecated: delay between write attempts. Configure the programmable handshake (script) instead.").
				Optional().Deprecated(),
		}, handshake.ConfigFields("opcua")...)...).
			Description("The handshake: either the deprecated read-back verification or the programmable handshake, never both.").
			// The same refusal the constructor enforces, caught at lint time.
			// The rule sees only what the user wrote, so the block's defaults
			// never trigger it.
			LintRule(handshakeConflictLint).
			Default(map[string]any{
				"enabled":              true,
				"readbackTimeoutMs":    2000,
				"maxWriteAttempts":     1,
				"timeBetweenRetriesMs": 1000,
			})).
		// nodeMappings sits outside the handshake block, so the block's rule
		// cannot see it; this rule runs on the whole output config instead.
		LintRule(nodeMappingsConflictLint)
}

// The deprecated and the programmable fields of the handshake block. Both
// shapes live under the same key; a config that sets one of each is refused,
// and the error names the two that conflict.
var (
	deprecatedHandshakeFields   = []string{"enabled", "readbackTimeoutMs", "maxWriteAttempts", "timeBetweenRetriesMs"}
	programmableHandshakeFields = handshake.FieldNames
)

// bloblangList renders names as a Bloblang array literal.
func bloblangList(names []string) string {
	return `["` + strings.Join(names, `", "`) + `"]`
}

// handshakeConflictLint refuses a handshake block that sets both shapes, or
// programmable fields without a script, wherever the config is linted.
var handshakeConflictLint = fmt.Sprintf(`let obj = if this.type() == "object" { this } else { {} }
let keys = $obj.keys()
let deprecated = %[1]s.filter(f -> $keys.contains(f))
let programmable = %[2]s.filter(f -> $keys.contains(f))
root = if $deprecated.length() > 0 && $programmable.length() > 0 {
	"the handshake block sets both the deprecated field " + $deprecated.index(0) + " and the programmable field " + $programmable.index(0) + ": configure either the deprecated read-back (%[3]s) or the programmable handshake (%[4]s), not both"
} else if $programmable.length() > 0 && !$keys.contains("%[5]s") {
	"the handshake block sets a programmable field but no script: the script is the handshake, and the block cannot run without one"
} else {
	deleted()
}`,
	bloblangList(deprecatedHandshakeFields), bloblangList(programmableHandshakeFields),
	strings.Join(deprecatedHandshakeFields, ", "), strings.Join(programmableHandshakeFields, ", "),
	handshake.FieldScript)

// nodeMappingsConflictLint refuses a config that sets nodeMappings together
// with a programmable handshake field, because the script performs the
// writes, and a config that sets neither, because then nothing is written.
// It counts only a non-empty list, as the constructor does.
var nodeMappingsConflictLint = fmt.Sprintf(`let obj = if this.type() == "object" { this } else { {} }
let mappings = if $obj.nodeMappings.type() == "array" { $obj.nodeMappings.length() } else { 0 }
let programmable = %[1]s.filter(f -> $obj.exists("handshake." + f))
root = if $mappings > 0 && $programmable.length() > 0 {
	"nodeMappings and a handshake script both say what to write, so the two cannot be combined: remove nodeMappings, or remove the handshake field " + $programmable.index(0)
} else if $mappings == 0 && $programmable.length() == 0 {
	"nothing would be written: set nodeMappings, or a handshake script that performs the writes"
} else {
	deleted()
}`, bloblangList(programmableHandshakeFields))

// firstFieldPresent returns the first of fields the config sets explicitly.
func firstFieldPresent(conf *service.ParsedConfig, fields []string) string {
	for _, f := range fields {
		if conf.Contains(f) {
			return f
		}
	}
	return ""
}

// newOPCUAOutput creates a new OPC UA output based on the provided configuration
func newOPCUAOutput(conf *service.ParsedConfig, mgr *service.Resources) (*OPCUAOutput, error) {
	var (
		nodeIDInterp, dataTypeInterp *service.InterpolatedString
		valueFrom                    string
	)
	// Parse the shared connection configuration
	conn, err := ParseConnectionConfig(conf, mgr)
	if err != nil {
		return nil, err
	}

	output := &OPCUAOutput{
		OPCUAConnection: conn,
	}

	// The handshake block carries either the deprecated read-back fields or
	// the programmable handshake, never both. Which shape the config chose
	// decides what else it needs: the script replaces nodeMappings.
	handshakeConf := conf.Namespace("handshake")
	deprecatedField := firstFieldPresent(handshakeConf, deprecatedHandshakeFields)
	programmableField := firstFieldPresent(handshakeConf, programmableHandshakeFields)
	if deprecatedField != "" && programmableField != "" {
		return nil, fmt.Errorf(
			"the handshake block sets both the deprecated field %q and the programmable field %q: configure either the deprecated read-back (%s) or the programmable handshake (%s), not both",
			deprecatedField, programmableField,
			strings.Join(deprecatedHandshakeFields, ", "),
			strings.Join(programmableHandshakeFields, ", "))
	}
	programmable := programmableField != ""

	// Parse node mappings: required on the deprecated path, refused on the
	// programmable one, because the script performs the writes.
	var nodeMappingsConf []*service.ParsedConfig
	if conf.Contains("nodeMappings") {
		nodeMappingsConf, err = conf.FieldObjectList("nodeMappings")
		if err != nil {
			return nil, err
		}
	}
	if programmable {
		if len(nodeMappingsConf) > 0 {
			return nil, fmt.Errorf(
				"nodeMappings and a handshake script both say what to write, so the two cannot be combined: remove nodeMappings, or remove the handshake field %s",
				programmableField)
		}
	} else if len(nodeMappingsConf) == 0 {
		return nil, fmt.Errorf("at least one node mapping is required in the 'nodeMappings' configuration. Please refer to the documentation for examples")
	}

	for i := 0; i < len(nodeMappingsConf); i++ {
		mapConf := nodeMappingsConf[i]

		// Get nodeId as InterpolatedString
		nodeIDInterp, err = mapConf.FieldInterpolatedString("nodeId")
		if err != nil {
			return nil, fmt.Errorf("nodeId is required in node mapping %d: %w", i, err)
		}

		// For validation during config parsing, we'll check if it's a static value
		// Dynamic values will be validated at runtime
		staticNodeID, exists := nodeIDInterp.Static()
		if exists && staticNodeID != "" {
			// Validate static nodeId format
			if _, err = ua.ParseNodeID(staticNodeID); err != nil {
				return nil, fmt.Errorf("invalid nodeId format in node mapping %d: %s. Expected format examples: 'ns=2;s=MyVariable', 'i=85', 'ns=3;i=1000'. Error: %w", i, staticNodeID, err)
			}
		}

		// Get valueFrom and validate it
		valueFrom, err = mapConf.FieldString("valueFrom")
		if err != nil {
			return nil, fmt.Errorf("valueFrom is required in node mapping %d: %w", i, err)
		}
		if valueFrom == "" {
			return nil, fmt.Errorf("valueFrom in node mapping %d cannot be empty. Please specify the message field to read the value from (e.g., 'value', 'data.temperature')", i)
		}

		// Get dataType as InterpolatedString
		dataTypeInterp, err = mapConf.FieldInterpolatedString("dataType")
		if err != nil {
			return nil, fmt.Errorf("dataType is required in node mapping %d: %w", i, err)
		}

		// For validation during config parsing, we'll check if it's a static value
		// Dynamic values will be validated at runtime
		staticDataType, exists := dataTypeInterp.Static()
		if exists && staticDataType != "" {
			// Validate static dataType is supported
			supportedTypes := []string{
				"Boolean", "SByte", "Byte", "Int16", "UInt16", "Int32", "UInt32",
				"Int64", "UInt64", "Float", "Double", "String", "DateTime",
			}
			validType := false
			for _, t := range supportedTypes {
				if staticDataType == t {
					validType = true
					break
				}
			}
			if !validType {
				return nil, fmt.Errorf("unsupported dataType '%s' in node mapping %d. Supported types are: %s",
					staticDataType, i, strings.Join(supportedTypes, ", "))
			}
		}

		output.NodeMappings = append(output.NodeMappings, NodeMapping{
			NodeID:    nodeIDInterp,
			ValueFrom: valueFrom,
			DataType:  dataTypeInterp,
		})
	}

	if programmable {
		// The programmable handshake. Everything that cannot run is refused
		// here, at config time: the engine compiles all three blocks and
		// checks the literal waits against the deadline.
		cfg, cfgErr := handshake.ParseConfig(handshakeConf)
		if cfgErr != nil {
			return nil, cfgErr
		}
		engine, engineErr := handshake.New(cfg, NewBinding(conn))
		if engineErr != nil {
			return nil, fmt.Errorf("the handshake block cannot run: %w", engineErr)
		}
		output.handshakeEngine = engine
		return output, nil
	}

	// The deprecated read-back, with the defaults a config that omits a
	// field has always fallen back to.
	if handshakeConf.Contains("enabled") {
		if output.HandshakeEnabled, err = handshakeConf.FieldBool("enabled"); err != nil {
			return nil, err
		}
	} else {
		output.HandshakeEnabled = true
	}
	if handshakeConf.Contains("readbackTimeoutMs") {
		if output.ReadbackTimeoutMs, err = handshakeConf.FieldInt("readbackTimeoutMs"); err != nil {
			return nil, err
		}
		// Zero and not just negative: verifyWrite builds its context with
		// exactly this timeout, so a zero one is dead on arrival -- every
		// read-back fails, every message is retried, forever. It passed the
		// "cannot be negative" check, which is the lesser half of the same
		// hole maxWriteAttempts: 0 was.
		if output.ReadbackTimeoutMs < 1 {
			return nil, fmt.Errorf(
				"handshake.readbackTimeoutMs is %d: it must be at least 1, or the read-back "+
					"times out before it starts and no message is ever confirmed",
				output.ReadbackTimeoutMs)
		}
		if err = refuseLongInterval("handshake.readbackTimeoutMs", output.ReadbackTimeoutMs); err != nil {
			return nil, err
		}
	} else {
		output.ReadbackTimeoutMs = 2000
	}
	if handshakeConf.Contains("maxWriteAttempts") {
		if output.MaxWriteAttempts, err = handshakeConf.FieldInt("maxWriteAttempts"); err != nil {
			return nil, err
		}
		// The write loop is `for attempt := 1; attempt <= MaxWriteAttempts`,
		// so a zero or negative value runs the body no times: nothing is
		// sent, the error it would have set stays nil, and every message is
		// reported written. The read-back lives inside the same loop, so it
		// does not run either. One unchecked integer turned the output into
		// a silent acknowledger, which is the worst thing a write flow can
		// be, so it is refused when the config loads.
		if output.MaxWriteAttempts < 1 {
			return nil, fmt.Errorf(
				"handshake.maxWriteAttempts is %d: it must be at least 1, or nothing is ever written "+
					"and every message is reported as delivered", output.MaxWriteAttempts)
		}
	} else {
		output.MaxWriteAttempts = 1
	}
	if handshakeConf.Contains("timeBetweenRetriesMs") {
		if output.TimeBetweenRetriesMs, err = handshakeConf.FieldInt("timeBetweenRetriesMs"); err != nil {
			return nil, err
		}
		if output.TimeBetweenRetriesMs < 0 {
			return nil, fmt.Errorf("handshake.timeBetweenRetriesMs is %d: a delay cannot be negative",
				output.TimeBetweenRetriesMs)
		}
		if err = refuseLongInterval("handshake.timeBetweenRetriesMs", output.TimeBetweenRetriesMs); err != nil {
			return nil, err
		}
	} else {
		output.TimeBetweenRetriesMs = 1000
	}

	return output, nil
}

// refuseLongInterval applies the handshake's hour rule to the deprecated
// read-back's own intervals.
//
// An hour is not a long wait, it is a wrong one: a unit mistake far more
// often than an intention, and the cost of taking it at face value is a
// bridge that reports healthy and delivers nothing, an hour at a time
// (Jeremy, 2026-11-26). The programmable path refuses these numbers at
// handshake.MaxInterval; the deprecated path never got the rule, so the
// very mistake it was written for was caught on one path and deployed on
// the other.
func refuseLongInterval(field string, ms int) error {
	const maxIntervalMs = int(time.Hour / time.Millisecond)
	if ms > maxIntervalMs {
		return fmt.Errorf(
			"%s is %d, longer than the %v a handshake is allowed: check the units -- this is milliseconds",
			field, ms, time.Hour)
	}
	return nil
}

// Connect establishes a connection to the OPC UA server
func (o *OPCUAOutput) Connect(ctx context.Context) error {
	if o.Client != nil {
		return nil
	}

	o.Log.Infof("Connecting to OPC UA server at %s", o.Endpoint)
	return o.connect(ctx)
}

// Close releases the programmable handshake engine, then the connection. On
// the deprecated path there is no engine and this is the connection's own
// Close, as before.
func (o *OPCUAOutput) Close(ctx context.Context) error {
	if o.handshakeEngine != nil {
		if err := o.handshakeEngine.Close(); err != nil {
			o.Log.Warnf("closing the handshake engine: %v", err)
		}
		o.handshakeClosed = true
	}
	return o.OPCUAConnection.Close(ctx)
}

// Write writes a message to the OPC UA server
func (o *OPCUAOutput) Write(ctx context.Context, msg *service.Message) error {
	if o.handshakeClosed {
		return service.ErrNotConnected
	}
	// Establish connection if not connected
	if o.Client == nil {
		if err := o.Connect(ctx); err != nil {
			return err
		}
	}

	// The programmable handshake runs the message's procedure against the
	// machine; the deprecated path continues below, unchanged.
	if o.handshakeEngine != nil {
		content, err := msg.AsStructured()
		if err != nil {
			return fmt.Errorf("%s the message is not JSON, so the script cannot see it: %w", handshakePersistentPrefix, err)
		}
		return o.runHandshake(ctx, content)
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

	for _, mapping := range o.NodeMappings {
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

		// Validate dataType at runtime
		supportedTypes := []string{
			"Boolean", "SByte", "Byte", "Int16", "UInt16", "Int32", "UInt32",
			"Int64", "UInt64", "Float", "Double", "String", "DateTime",
		}
		validType := false
		for _, t := range supportedTypes {
			if dataType == t {
				validType = true
				break
			}
		}
		if !validType {
			return fmt.Errorf("unsupported dataType '%s'. Supported types are: %s",
				dataType, strings.Join(supportedTypes, ", "))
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

			// If handshake is enabled, verify the write
			if o.HandshakeEnabled {
				if err := o.verifyWrite(ctx, nodeID, variant); err != nil {
					writeErr = fmt.Errorf("handshake verification failed for node %s (attempt %d/%d): %w",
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

// The prefixes that carry a handshake's class to the flow. The flow sees only
// the error text, so a flow that routes by class matches on these.
const (
	handshakeTransientPrefix  = "handshake ended transient:"
	handshakePersistentPrefix = "handshake ended persistent:"
)

// runHandshake runs one write request through the configured handshake
// script, where content is the message as the script sees it. The output
// never retries a handshake itself: it hands the message back with its class
// in the error text, and the flow decides what to do with it.
func (o *OPCUAOutput) runHandshake(ctx context.Context, content any) error {
	msg, ok := content.(map[string]any)
	if !ok {
		return fmt.Errorf("%s the message is %T, not a JSON object, so the script cannot see it", handshakePersistentPrefix, content)
	}
	result := o.handshakeEngine.Run(ctx, msg)
	// A run cut short because the pipeline is stopping says nothing about the
	// message: the engine reports it like its own deadline, as persistent, but
	// the message is handed back without a class so it is not parked.
	if ctx.Err() != nil && result.Outcome != handshake.Delivered {
		return fmt.Errorf("handshake interrupted because the output is stopping: %w", result.Err)
	}
	switch result.Outcome {
	case handshake.Delivered:
		// The machine has the write request and acted on it. A cleanup that
		// did not finish does not change that; the flow is told, not asked to
		// run the message again.
		if result.CleanupErr != nil {
			o.Log.Warnf("handshake delivered, but onSuccess did not finish: %v", result.CleanupErr)
		}
		o.Log.Debugf("handshake delivered: %v", result.Data)
		return nil
	case handshake.Transient:
		return fmt.Errorf("%s %w", handshakeTransientPrefix, result.Err)
	case handshake.Persistent:
		err := fmt.Errorf("%s %w", handshakePersistentPrefix, result.Err)
		if result.CleanupErr != nil {
			err = fmt.Errorf("%w; onError did not finish, so the machine's state is unknown: %w", err, result.CleanupErr)
		}
		return err
	default:
		return fmt.Errorf("%s the handshake ended with an unknown outcome %v: %w", handshakePersistentPrefix, result.Outcome, result.Err)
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
