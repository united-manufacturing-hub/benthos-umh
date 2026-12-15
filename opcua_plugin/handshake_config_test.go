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

package opcua_plugin

import (
	"strings"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// These are the deprecation-path tests: the deprecated read-back fields
// live in their own `readback` block next to the programmable `handshake`
// block, a config that sets both is refused, and a config that sets only
// the readback fields keeps the deprecated read-back's behavior and
// defaults.

// parseOutputForTest runs one output config through the same parse the
// stream builder performs, and returns the constructed output.
func parseOutputForTest(t *testing.T, yamlConfig string) (*OPCUAOutput, error) {
	t.Helper()
	conf, err := opcuaOutputConfig().ParseYAML(yamlConfig, nil)
	if err != nil {
		return nil, err
	}
	return newOPCUAOutput(conf, service.MockResources())
}

// readbackYAML is a config that sets only the deprecated read-back fields.
const readbackYAML = `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
readback:
  enabled: true
  readbackTimeoutMs: 3000
  maxWriteAttempts: 3
  timeBetweenRetriesMs: 500
`

// A config with only the readback fields parses into the deprecated read-back's
// fields, unchanged.
func TestHandshakeConfig_DeprecatedFieldsOnlyConfigureTheReadBack(t *testing.T) {
	output, err := parseOutputForTest(t, readbackYAML)
	if err != nil {
		t.Fatalf("a config with only the deprecated fields must still parse: %v", err)
	}
	if !output.ReadbackEnabled {
		t.Error("ReadbackEnabled: got false, want true")
	}
	if output.ReadbackTimeoutMs != 3000 {
		t.Errorf("ReadbackTimeoutMs: got %d, want 3000", output.ReadbackTimeoutMs)
	}
	if output.MaxWriteAttempts != 3 {
		t.Errorf("MaxWriteAttempts: got %d, want 3", output.MaxWriteAttempts)
	}
	if output.TimeBetweenRetriesMs != 500 {
		t.Errorf("TimeBetweenRetriesMs: got %d, want 500", output.TimeBetweenRetriesMs)
	}
	if output.handshakeEngine != nil {
		t.Error("the deprecated fields must not build a programmable engine")
	}
}

// A partial readback config gets the deprecated defaults for the fields it omits.
func TestHandshakeConfig_PartialDeprecatedFieldsGetTheDeprecatedDefaults(t *testing.T) {
	output, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
readback:
  enabled: false
`)
	if err != nil {
		t.Fatalf("partial deprecated config must parse: %v", err)
	}
	if output.ReadbackEnabled {
		t.Error("ReadbackEnabled: got true, want false")
	}
	if output.ReadbackTimeoutMs != 2000 {
		t.Errorf("ReadbackTimeoutMs: got %d, want the default 2000", output.ReadbackTimeoutMs)
	}
	if output.MaxWriteAttempts != 1 {
		t.Errorf("MaxWriteAttempts: got %d, want the default 1", output.MaxWriteAttempts)
	}
	if output.TimeBetweenRetriesMs != 1000 {
		t.Errorf("TimeBetweenRetriesMs: got %d, want the default 1000", output.TimeBetweenRetriesMs)
	}
}

// A config with no readback block at all gets the deprecated defaults, and
// so does an empty one; an empty handshake block is just a config that
// wrote no programmable field, which is the same thing.
func TestHandshakeConfig_NoReadbackBlockGetsTheDeprecatedDefaults(t *testing.T) {
	for name, yamlConfig := range map[string]string{
		"no readback block": `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
`,
		"empty readback block": `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
readback: {}
`,
		"empty handshake block": `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
handshake: {}
`,
	} {
		t.Run(name, func(t *testing.T) {
			output, err := parseOutputForTest(t, yamlConfig)
			if err != nil {
				t.Fatalf("must parse: %v", err)
			}
			if !output.ReadbackEnabled {
				t.Error("ReadbackEnabled: got false, want true")
			}
			if output.ReadbackTimeoutMs != 2000 {
				t.Errorf("ReadbackTimeoutMs: got %d, want 2000", output.ReadbackTimeoutMs)
			}
			if output.MaxWriteAttempts != 1 {
				t.Errorf("MaxWriteAttempts: got %d, want 1", output.MaxWriteAttempts)
			}
			if output.TimeBetweenRetriesMs != 1000 {
				t.Errorf("TimeBetweenRetriesMs: got %d, want 1000", output.TimeBetweenRetriesMs)
			}
			if output.handshakeEngine != nil {
				t.Error("no engine may be built for the deprecated shape")
			}
		})
	}
}

// programmableHandshakeYAML has only the programmable fields and no
// nodeMappings, because the script performs the writes.
const programmableHandshakeYAML = `
endpoint: "opc.tcp://localhost:4840"
handshake:
  script: |
    const APPLY = { nodeId: "ns=2;s=Machine.Apply", dataType: "Boolean" };
    if (opcua.read(APPLY) !== false) { return opcua.error_not_ready(); }
    opcua.write({ nodeId: "ns=2;s=Machine.Value", dataType: "Int32" }, msg.payload.value);
    opcua.write(APPLY, true);
    return opcua.success({ value: msg.payload.value });
  onSuccess: |
    opcua.write({ nodeId: "ns=2;s=Machine.Apply", dataType: "Boolean" }, false);
  onError: |
    opcua.write({ nodeId: "ns=2;s=Machine.Apply", dataType: "Boolean" }, false);
  maxScriptRuntimeMs: 120000
  maxOnSuccessRuntimeMs: 15000
  maxOnErrorRuntimeMs: 15000
`

// A config with only the programmable fields builds the engine and needs no
// nodeMappings.
func TestHandshakeConfig_ProgrammableFieldsOnlyBuildsTheEngine(t *testing.T) {
	output, err := parseOutputForTest(t, programmableHandshakeYAML)
	if err != nil {
		t.Fatalf("a config with only the programmable fields must parse: %v", err)
	}
	if output.handshakeEngine == nil {
		t.Fatal("the programmable fields must build a handshake engine")
	}
	defer output.handshakeEngine.Close()
}

// The three deadlines are optional on the programmable path, with the documented
// defaults standing in for the ones the config omits.
func TestHandshakeConfig_ProgrammableFieldsWithoutDeadlinesBuild(t *testing.T) {
	output, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
handshake:
  script: |
    return opcua.success({});
`)
	if err != nil {
		t.Fatalf("deadlines the config omits must default: %v", err)
	}
	if output.handshakeEngine == nil {
		t.Fatal("the programmable fields must build a handshake engine")
	}
	defer output.handshakeEngine.Close()
}

// A config that sets a readback field and a handshake field is refused, and
// the error names the two that conflict, with their blocks.
func TestHandshakeConfig_DeprecatedAndProgrammableFieldsConflict(t *testing.T) {
	_, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
readback:
  enabled: true
  readbackTimeoutMs: 2000
handshake:
  script: |
    return opcua.success({});
`)
	if err == nil {
		t.Fatal("a config that sets both blocks must be refused")
	}
	for _, want := range []string{"readback.enabled", "handshake.script"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error must name the conflicting field %q: %v", want, err)
		}
	}
}

// Every readback field conflicts with every handshake field, and each pair
// is named.
func TestHandshakeConfig_EveryDeprecatedFieldConflictsWithEveryProgrammableOne(t *testing.T) {
	// One type-valid value per field, so the pair is refused for the
	// conflict, not for its shape.
	values := map[string]string{
		"enabled":               "true",
		"readbackTimeoutMs":     "2000",
		"maxWriteAttempts":      "1",
		"timeBetweenRetriesMs":  "1000",
		"script":                "\"return opcua.success({});\"",
		"onSuccess":             "''",
		"onError":               "''",
		"maxScriptRuntimeMs":    "1000",
		"maxOnSuccessRuntimeMs": "1000",
		"maxOnErrorRuntimeMs":   "1000",
	}
	deprecatedFields := []string{"enabled", "readbackTimeoutMs", "maxWriteAttempts", "timeBetweenRetriesMs"}
	programmableFields := []string{"script", "onSuccess", "onError", "maxScriptRuntimeMs", "maxOnSuccessRuntimeMs", "maxOnErrorRuntimeMs"}
	for _, deprecated := range deprecatedFields {
		for _, field := range programmableFields {
			yamlConfig := `
endpoint: "opc.tcp://localhost:4840"
readback:
  ` + deprecated + `: ` + values[deprecated] + `
handshake:
  ` + field + `: ` + values[field] + `
`
			_, err := parseOutputForTest(t, yamlConfig)
			if err == nil {
				t.Errorf("readback.%s with handshake.%s must be refused", deprecated, field)
				continue
			}
			if !strings.Contains(err.Error(), "readback."+deprecated) || !strings.Contains(err.Error(), "handshake."+field) {
				t.Errorf("the error must name both readback.%s and handshake.%s: %v", deprecated, field, err)
			}
		}
	}
}

// A read-back field still written under the handshake key, where it lived
// before the blocks split, is refused with the field's new home rather than
// dropped: dropping it would silently turn the read-back, on by default,
// back on.
func TestHandshakeConfig_AReadBackFieldUnderHandshakeNamesItsNewHome(t *testing.T) {
	for name, yamlConfig := range map[string]string{
		"enabled": `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
handshake:
  enabled: false
`,
		"maxWriteAttempts": `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
handshake:
  maxWriteAttempts: 3
`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseOutputForTest(t, yamlConfig)
			if err == nil {
				t.Fatal("a read-back field under handshake must be refused, not dropped")
			}
			for _, want := range []string{"readback", name} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error must say %q: %v", want, err)
				}
			}
		})
	}
}

// The programmable path without a script is refused: the script is the handshake.
func TestHandshakeConfig_ProgrammableWithoutScriptIsRefused(t *testing.T) {
	_, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
handshake:
  onSuccess: ""
  onError: ""
  maxScriptRuntimeMs: 1000
`)
	if err == nil {
		t.Fatal("the programmable path without a script must be refused")
	}
	if !strings.Contains(err.Error(), "script") {
		t.Errorf("the error must name the script: %v", err)
	}
}

// A script that does not compile is refused at config time, not against a
// machine.
func TestHandshakeConfig_ProgrammableScriptMustCompile(t *testing.T) {
	_, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
handshake:
  script: |
    this is not ( javascript
`)
	if err == nil {
		t.Fatal("a script that does not compile must be refused at config time")
	}
}

// Literal waits that exceed the script's deadline are refused.
func TestHandshakeConfig_ProgrammableWaitsMustFitTheDeadline(t *testing.T) {
	_, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
handshake:
  maxScriptRuntimeMs: 1000
  script: |
    opcua.wait_until({ nodeId: "ns=2;s=Loaded" }, v => v === true, 30000);
    return opcua.success({});
`)
	if err == nil {
		t.Fatal("waits that exceed the deadline must be refused at config time")
	}
}

// The node mappings are the deprecated fixed write; the script replaces them,
// so the two cannot be combined.
func TestHandshakeConfig_ProgrammablePathRefusesNodeMappings(t *testing.T) {
	_, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
handshake:
  script: |
    return opcua.success({});
`)
	if err == nil {
		t.Fatal("nodeMappings with a handshake script must be refused")
	}
	for _, want := range []string{"nodeMappings", "script"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error must name %q: %v", want, err)
		}
	}
}

// The deprecated path still requires the node mappings, as it always did.
func TestHandshakeConfig_DeprecatedPathStillRequiresNodeMappings(t *testing.T) {
	_, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
readback:
  enabled: true
`)
	if err == nil {
		t.Fatal("the deprecated path without nodeMappings must be refused")
	}
	if !strings.Contains(err.Error(), "node mapping") {
		t.Errorf("the error must still speak of node mappings: %v", err)
	}
}

// The three deadlines are positive and at most an hour whenever they reach the engine. Omitted,
// they fall back to the documented defaults; set to zero or below, the
// config is refused, because the engine reads a zero cleanup budget as "no
// limit" and a cleanup that hangs would hang the output with nothing
// logged. This is the config surface's half of that engine defect's fix.
func TestHandshakeConfig_DeadlinesArePositiveWhenTheyReachTheEngine(t *testing.T) {
	conf, err := opcuaOutputConfig().ParseYAML(`
endpoint: "opc.tcp://localhost:4840"
handshake:
  script: |
    return opcua.success({});
`, nil)
	if err != nil {
		t.Fatalf("the config must parse: %v", err)
	}
	cfg, err := handshake.ParseConfig(conf.Namespace("handshake"))
	if err != nil {
		t.Fatalf("a config that omits every deadline must parse: %v", err)
	}
	if cfg.MaxScriptRuntime != 120*time.Second {
		t.Errorf("MaxScriptRuntime: got %v, want the documented default 120s", cfg.MaxScriptRuntime)
	}
	if cfg.MaxOnSuccessRuntime != 15*time.Second {
		t.Errorf("MaxOnSuccessRuntime: got %v, want the documented default 15s", cfg.MaxOnSuccessRuntime)
	}
	if cfg.MaxOnErrorRuntime != 15*time.Second {
		t.Errorf("MaxOnErrorRuntime: got %v, want the documented default 15s", cfg.MaxOnErrorRuntime)
	}
	if cfg.PollInterval != 100*time.Millisecond {
		t.Errorf("PollInterval: got %v, want the documented 100ms", cfg.PollInterval)
	}

	// Set to zero or below: refused, naming the field. Zero is the one a
	// user reaches for when they want "no deadline", and the one the engine
	// would read as unbounded.
	for _, field := range []string{"maxScriptRuntimeMs", "maxOnSuccessRuntimeMs", "maxOnErrorRuntimeMs"} {
		// 3600001 is just over the hour; 18446744073710 overflows a Duration
		// and would wrap to under a millisecond if it were converted first.
		for _, value := range []string{"0", "-1", "3600001", "18446744073710"} {
			yamlConfig := `
endpoint: "opc.tcp://localhost:4840"
handshake:
  script: |
    return opcua.success({});
  ` + field + `: ` + value + "\n"
			_, err := parseOutputForTest(t, yamlConfig)
			if err == nil {
				t.Errorf("handshake.%s: %s must be refused", field, value)
				continue
			}
			if !strings.Contains(err.Error(), field) {
				t.Errorf("the error must name %q: %v", field, err)
			}
			want := "positive"
			if !strings.HasPrefix(value, "-") && value != "0" {
				want = "at most 3600000"
			}
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the error must say %q: %v", want, err)
			}
		}
	}
}

// The same four configs through the stream builder, which is the deploy-time
// path a user's config actually takes.
func TestHandshakeConfig_StreamBuilder(t *testing.T) {
	bothBlocks := `
endpoint: "opc.tcp://localhost:4840"
readback:
  enabled: true
handshake:
  script: |
    return opcua.success({});
`
	cases := []struct {
		name    string
		yaml    string
		wantErr bool
	}{
		{name: "only readback fields builds", yaml: readbackYAML},
		{name: "only programmable fields builds", yaml: programmableHandshakeYAML},
		{name: "both is refused", yaml: bothBlocks, wantErr: true},
		{
			name: "neither builds",
			yaml: `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			builder := service.NewStreamBuilder()
			if err := builder.SetLoggerYAML(`level: off`); err != nil {
				t.Fatal(err)
			}
			err := builder.AddOutputYAML("opcua:\n" + indentForBuilder(tc.yaml))
			if tc.wantErr && err == nil {
				stream, buildErr := builder.Build()
				if buildErr == nil {
					_ = stream
					t.Fatal("expected the stream build to fail")
				}
				err = buildErr
			}
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			// A refusal here leaves the builder with no output, and Build on
			// an empty builder succeeds, so falling through would let a lint
			// that wrongly refuses a valid config pass unnoticed.
			if err != nil {
				t.Fatalf("expected the config to be accepted, AddOutputYAML refused it: %v", err)
			}
			if _, err := builder.Build(); err != nil {
				t.Fatalf("expected the config to build: %v", err)
			}
		})
	}
}

// indentForBuilder indents a whole config by two spaces so it fits under the
// `opcua:` key.
func indentForBuilder(yamlConfig string) string {
	lines := strings.Split(strings.TrimPrefix(yamlConfig, "\n"), "\n")
	for i, line := range lines {
		if strings.TrimSpace(line) != "" {
			lines[i] = "  " + line
		}
	}
	return strings.Join(lines, "\n")
}

// The deprecated read-back path's numbers are refused when they cannot work.
//
// maxWriteAttempts is the one that matters. The write loop is
// `for attempt := 1; attempt <= MaxWriteAttempts`, so zero or less runs it
// no times: nothing reaches the machine, the error it would have set stays
// nil, and Write returns success for every message. The read-back is inside
// the same loop, so it does not run either. A single unchecked integer
// turned the output into a silent acknowledger.
func TestDeprecatedHandshake_RefusesNumbersThatCannotWork(t *testing.T) {
	for _, tc := range []struct {
		name, yaml, says string
	}{
		{
			name: "maxWriteAttempts of zero writes nothing and acknowledges everything",
			yaml: "maxWriteAttempts: 0",
			says: "at least 1",
		},
		{
			name: "a negative maxWriteAttempts does the same",
			yaml: "maxWriteAttempts: -3",
			says: "at least 1",
		},
		{
			name: "a negative readback timeout",
			yaml: "readbackTimeoutMs: -5000",
			// One rule covers negative and zero now: both are a read-back
			// that cannot succeed, and splitting them said "cannot be
			// negative" to a user whose zero was just as dead.
			says: "at least 1",
		},
		{
			name: "a negative delay between retries",
			yaml: "maxWriteAttempts: 2\n  timeBetweenRetriesMs: -1000",
			says: "cannot be negative",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
readback:
  enabled: true
  `+tc.yaml+`
`)
			if err == nil {
				t.Fatalf("a config with %q was accepted", tc.yaml)
			}
			if !strings.Contains(err.Error(), tc.says) {
				t.Errorf("the refusal should say %q, got %v", tc.says, err)
			}
		})
	}
}

// The deprecated read-back's own numbers, checked at the one moment the
// mistake is still cheap.
//
// An hour is not a long wait, it is a wrong one, a unit mistake far more
// often than an intention, and both paths refuse it. A zero read-back
// timeout is refused too: verifyWrite builds its context with exactly this
// number, so the read would be dead on arrival and every message retried
// forever.
func TestHandshakeConfig_TheDeprecatedNumbersAreBounded(t *testing.T) {
	config := func(field, value string) string {
		return `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
readback:
  enabled: true
  ` + field + `: ` + value + `
`
	}

	for _, tc := range []struct {
		name    string
		field   string
		value   string
		wantErr string
	}{
		{"an hour-long read-back timeout", "readbackTimeoutMs", "3600001", "check the units"},
		{"an hour-long retry delay", "timeBetweenRetriesMs", "3600001\n  maxWriteAttempts: 2", "check the units"},
		{"a read-back timeout of zero", "readbackTimeoutMs", "0", "at least 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseOutputForTest(t, config(tc.field, tc.value))
			if err == nil {
				t.Fatalf("readback.%s: %s was accepted", tc.field, tc.value)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("refused for the wrong reason: %v", err)
			}
		})
	}

	// Exactly an hour is allowed, as it is on the programmable path, so the
	// boundary is the rule and not an off-by-one.
	for _, field := range []string{"readbackTimeoutMs", "timeBetweenRetriesMs"} {
		if _, err := parseOutputForTest(t, config(field, "3600000")); err != nil {
			t.Errorf("readback.%s: exactly the limit must be allowed, got %v", field, err)
		}
	}
}

// With the read-back disabled, verifyWrite never runs and its timeout is
// never read, so the timeout is not checked: a config that disabled the
// read-back and left any number there was accepted before the checks above
// existed, and it still is.
func TestHandshakeConfig_ADisabledReadbackIgnoresItsTimeout(t *testing.T) {
	for _, value := range []string{"0", "-5000", "3600001"} {
		output, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
readback:
  enabled: false
  readbackTimeoutMs: `+value+`
`)
		if err != nil {
			t.Errorf("readbackTimeoutMs: %s with the read-back disabled was refused: %v", value, err)
			continue
		}
		if output.ReadbackEnabled {
			t.Errorf("readbackTimeoutMs: %s: the read-back should stay disabled", value)
		}
	}
}

// With a single write attempt, Write never waits between attempts, so the
// delay is never read and not checked: a legacy config that left any number
// there next to the default of one attempt keeps starting.
func TestHandshakeConfig_ASingleAttemptIgnoresTheRetryDelay(t *testing.T) {
	for _, value := range []string{"-1", "3600001"} {
		output, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
readback:
  enabled: false
  maxWriteAttempts: 1
  timeBetweenRetriesMs: `+value+`
`)
		if err != nil {
			t.Errorf("timeBetweenRetriesMs: %s with one attempt was refused: %v", value, err)
			continue
		}
		if output.MaxWriteAttempts != 1 {
			t.Errorf("timeBetweenRetriesMs: %s: MaxWriteAttempts got %d, want 1", value, output.MaxWriteAttempts)
		}
	}
}

// A script that is only whitespace or comments would end every message
// without an ending, so it is refused at startup like a missing one.
func TestHandshakeConfig_ABlankScriptIsRefused(t *testing.T) {
	_, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
handshake:
  script: "   \n  "
`)
	if err == nil || !strings.Contains(err.Error(), "handshake.script is empty") {
		t.Fatalf("a blank script must be refused, naming handshake.script: %v", err)
	}
}

// nodeMappings next to a programmable field but no script is refused for the
// missing script, the mistake the config actually makes, and the error names
// the field it found.
func TestHandshakeConfig_NodeMappingsWithOnlyOnSuccessNamesTheMissingScript(t *testing.T) {
	_, err := parseOutputForTest(t, `
endpoint: "opc.tcp://localhost:4840"
nodeMappings:
  - nodeId: "ns=2;s=Setpoint"
    valueFrom: "value"
    dataType: "Int32"
handshake:
  onSuccess: |
    return;
`)
	if err == nil {
		t.Fatal("a programmable field without a script must be refused")
	}
	for _, want := range []string{"programmable field onSuccess", "no script"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error must say %q: %v", want, err)
		}
	}
}
