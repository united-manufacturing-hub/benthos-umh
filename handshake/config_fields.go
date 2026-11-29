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

package handshake

import (
	"fmt"
	"strings"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// The config field names of a programmable handshake, as a user writes them
// in an output's handshake block.
const (
	FieldScript                = "script"
	FieldOnSuccess             = "onSuccess"
	FieldOnError               = "onError"
	FieldMaxScriptRuntimeMs    = "maxScriptRuntimeMs"
	FieldMaxOnSuccessRuntimeMs = "maxOnSuccessRuntimeMs"
	FieldMaxOnErrorRuntimeMs   = "maxOnErrorRuntimeMs"
)

// FieldNames lists the programmable handshake's fields in the order
// ConfigFields declares them. An output uses it to tell the programmable
// handshake apart from its own fields in the same block.
var FieldNames = []string{
	FieldScript, FieldOnSuccess, FieldOnError,
	FieldMaxScriptRuntimeMs, FieldMaxOnSuccessRuntimeMs, FieldMaxOnErrorRuntimeMs,
}

// The deadlines a config that omits them gets, and wait_until's poll when a
// call does not set pollMs.
const (
	DefaultMaxScriptRuntime  = 120 * time.Second
	DefaultMaxCleanupRuntime = 15 * time.Second
	DefaultPollInterval      = 100 * time.Millisecond
)

// ConfigFields returns the fields of a programmable handshake, for an
// output's handshake block. namespace is the word the script calls the
// protocol by, the Binding's Namespace, such as "opcua".
//
// The fields declare no Default: an output tells which shape a config chose
// by the fields it sets, and a default would make every field look set.
func ConfigFields(namespace string) []*service.ConfigField {
	return []*service.ConfigField{
		service.NewStringField(FieldScript).
			Description(fmt.Sprintf("The handshake, in JavaScript. It runs once per message, sees the message as msg, talks to the machine through %[1]s.read, %[1]s.write and %[1]s.wait_until, and ends by returning %[1]s.success(obj), %[1]s.error_not_ready(), %[1]s.error_transient(detail) or %[1]s.error_persistent(detail).", namespace)).
			Optional().
			Example(fmt.Sprintf(`if (%[1]s.read({ nodeId: "ns=2;s=Ready" }) !== true) { return %[1]s.error_not_ready(); } %[1]s.write({ nodeId: "ns=2;s=Setpoint", dataType: "Int32" }, msg.value); return %[1]s.success();`, namespace)),
		service.NewStringField(FieldOnSuccess).
			Description("Runs after the script returned success, usually to drop the flag that made the machine act. May be empty.").
			Optional(),
		service.NewStringField(FieldOnError).
			Description("Runs whenever the script did not succeed, the deadline included, and must return the machine to a state it can be asked from. May be empty.").
			Optional(),
		service.NewIntField(FieldMaxScriptRuntimeMs).
			Description(fmt.Sprintf("The script's deadline in milliseconds, at most %d. It stops a runaway, it does not pace a machine: it must comfortably exceed the waits the script performs.", MaxInterval.Milliseconds())).
			Optional().
			Example(DefaultMaxScriptRuntime.Milliseconds()),
		service.NewIntField(FieldMaxOnSuccessRuntimeMs).
			Description(fmt.Sprintf("The onSuccess block's deadline in milliseconds, at most %d.", MaxInterval.Milliseconds())).
			Optional().
			Example(DefaultMaxCleanupRuntime.Milliseconds()),
		service.NewIntField(FieldMaxOnErrorRuntimeMs).
			Description(fmt.Sprintf("The onError block's deadline in milliseconds, at most %d.", MaxInterval.Milliseconds())).
			Optional().
			Example(DefaultMaxCleanupRuntime.Milliseconds()),
	}
}

// ParseConfig reads a programmable handshake from an output's handshake
// block, the ParsedConfig of that block. The script is required; a deadline
// that is omitted takes its default. Errors name the field as the user wrote
// it. The blocks are compiled later, by New.
func ParseConfig(conf *service.ParsedConfig) (Config, error) {
	cfg := Config{PollInterval: DefaultPollInterval}
	var err error
	if cfg.Script, err = optionalString(conf, FieldScript); err != nil {
		return cfg, err
	}
	if strings.TrimSpace(cfg.Script) == "" {
		return cfg, fmt.Errorf("handshake.%s is empty: the script is the handshake, and the block cannot run without one", FieldScript)
	}
	if cfg.OnSuccess, err = optionalString(conf, FieldOnSuccess); err != nil {
		return cfg, err
	}
	if cfg.OnError, err = optionalString(conf, FieldOnError); err != nil {
		return cfg, err
	}
	if cfg.MaxScriptRuntime, err = deadline(conf, FieldMaxScriptRuntimeMs, DefaultMaxScriptRuntime); err != nil {
		return cfg, err
	}
	if cfg.MaxOnSuccessRuntime, err = deadline(conf, FieldMaxOnSuccessRuntimeMs, DefaultMaxCleanupRuntime); err != nil {
		return cfg, err
	}
	if cfg.MaxOnErrorRuntime, err = deadline(conf, FieldMaxOnErrorRuntimeMs, DefaultMaxCleanupRuntime); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// optionalString reads a string field, or "" when the config omits it.
func optionalString(conf *service.ParsedConfig, name string) (string, error) {
	if !conf.Contains(name) {
		return "", nil
	}
	return conf.FieldString(name)
}

// deadline reads a deadline in milliseconds. It is range-checked before it
// becomes a Duration, because a huge millisecond count overflows the
// conversion and would wrap around to a tiny deadline.
func deadline(conf *service.ParsedConfig, name string, def time.Duration) (time.Duration, error) {
	if !conf.Contains(name) {
		return def, nil
	}
	ms, err := conf.FieldInt(name)
	if err != nil {
		return 0, err
	}
	if ms <= 0 {
		return 0, fmt.Errorf("handshake.%s is %d: a deadline must be positive", name, ms)
	}
	if err := CheckMaxMillis("handshake."+name, ms); err != nil {
		return 0, err
	}
	return time.Duration(ms) * time.Millisecond, nil
}

// CheckMaxMillis refuses a millisecond config value above MaxInterval; one
// hour itself is allowed. It names field as the user wrote it, so the
// handshake block's deadline and an output's own millisecond fields are
// refused in the same words. It checks only the upper bound; each field has
// its own lower one.
func CheckMaxMillis(field string, ms int) error {
	if int64(ms) > MaxInterval.Milliseconds() {
		return fmt.Errorf("%s is %d: at most %d (one hour) is allowed; check the units, this is milliseconds",
			field, ms, MaxInterval.Milliseconds())
	}
	return nil
}
