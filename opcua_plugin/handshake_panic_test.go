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
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/gopcua/opcua/ua"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// A panic in the binding is a bug in this bridge, not a script fault: the
// run's error says so in one line, and the Go stack the panic was raised on
// is in the log at error level, for whoever debugs the bug.
func TestRunHandshake_LogsTheStackOfABindingPanic(t *testing.T) {
	var logged bytes.Buffer
	logger := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logged, nil)))
	fake := &fakeMachine{
		readFn: func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error) {
			panic("the fake machine broke")
		},
	}
	engine, err := handshake.New(handshake.Config{
		Script:              `opcua.read({ nodeId: "ns=2;s=Ready" }); return opcua.success({});`,
		MaxScriptRuntime:    5 * time.Second,
		MaxOnSuccessRuntime: 5 * time.Second,
		MaxOnErrorRuntime:   5 * time.Second,
		PollInterval:        100 * time.Millisecond,
	}, &binding{client: func() opcuaClient { return fake }})
	if err != nil {
		t.Fatalf("build the engine: %v", err)
	}
	output := &OPCUAOutput{
		OPCUAConnection: &OPCUAConnection{Log: logger},
		handshakeEngine: engine,
	}
	defer func() { _ = output.Close(context.Background()) }()

	err = output.runHandshake(context.Background(), structuredMessage(map[string]any{}))
	assertOutcome(t, err, "persistent")
	var bindingPanic *handshake.BindingPanicError
	if !errors.As(err, &bindingPanic) {
		t.Fatalf("the run must carry the binding's panic, got %v", err)
	}
	if !strings.Contains(logged.String(), "the binding panicked during read") {
		t.Errorf("the log must carry the panic's one line, got %q", logged.String())
	}
	if !strings.Contains(logged.String(), "goroutine") {
		t.Errorf("the log must carry the panic's Go stack, got %q", logged.String())
	}
}

// logPanicStack logs a script panic's stack the same way, and a fault that
// is not a panic logs nothing.
func TestLogPanicStack(t *testing.T) {
	var logged bytes.Buffer
	logger := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logged, nil)))
	stack := []byte("goroutine 1 [running]...")
	logPanicStack(logger, fmt.Errorf("the run: %w", &handshake.ScriptPanicError{Value: 42, Stack: stack}))
	if !strings.Contains(logged.String(), "the engine panicked while running the script: 42") ||
		!strings.Contains(logged.String(), "goroutine 1") {
		t.Errorf("a script panic must log its line and its stack, got %q", logged.String())
	}

	logged.Reset()
	logPanicStack(logger, errors.New("a fault that is not a panic"))
	if logged.Len() != 0 {
		t.Errorf("a fault that is not a panic must log nothing, got %q", logged.String())
	}

	logPanicStack(nil, errors.New("nil logger must be safe"))
}
