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
	"errors"
	"fmt"
	"testing"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// The flow routes by the text's prefix, so the prefix carries the class, and
// errors.Is and errors.As reach both the fault and the cleanup's error.
func TestOutcomeError(t *testing.T) {
	fault := fmt.Errorf("write ns=2;s=Apply failed: %w", handshake.ErrPersistent)
	cleanup := errors.New("onError did not finish: write ns=2;s=Reset failed: EOF")

	cases := []struct {
		name string
		err  *outcomeError
		want string
	}{
		{
			"transient",
			&outcomeError{Outcome: handshake.Transient, Err: errors.New("machine not ready")},
			"handshake ended transient: machine not ready",
		},
		{
			"persistent",
			&outcomeError{Outcome: handshake.Persistent, Err: fault},
			"handshake ended persistent: " + fault.Error(),
		},
		{
			"persistent with a cleanup that did not finish",
			&outcomeError{Outcome: handshake.Persistent, Err: fault, CleanupErr: cleanup},
			"handshake ended persistent: " + fault.Error() + "; the machine's state is unknown: " + cleanup.Error(),
		},
		{
			"an unknown outcome reads as persistent",
			&outcomeError{Outcome: handshake.Outcome(42), Err: fault},
			"handshake ended persistent: unknown outcome Outcome(42): " + fault.Error(),
		},
		{
			"delivered is not a failure and reads as persistent",
			&outcomeError{Outcome: handshake.Delivered, Err: fault},
			"handshake ended persistent: unknown outcome delivered: " + fault.Error(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}

	var err error = &outcomeError{Outcome: handshake.Persistent, Err: fault, CleanupErr: cleanup}
	if !errors.Is(err, handshake.ErrPersistent) {
		t.Error("errors.Is does not reach the fault")
	}
	if !errors.Is(err, cleanup) {
		t.Error("errors.Is does not reach the cleanup's error")
	}
	var oe *outcomeError
	if !errors.As(err, &oe) || oe.Outcome != handshake.Persistent {
		t.Errorf("errors.As: got %v", oe)
	}
	if errs := (&outcomeError{Outcome: handshake.Transient, Err: fault}).Unwrap(); len(errs) != 1 || !errors.Is(errs[0], fault) {
		t.Errorf("Unwrap without a cleanup error: got %v, want only the fault", errs)
	}
}

// errors.As reaches a typed fault through an outcomeError, whatever the
// outcome, so a caller can read the status a binding wrapped.
func TestOutcomeError_AsReachesTheWrappedFault(t *testing.T) {
	status := &statusFault{code: "BadTypeMismatch"}
	fault := fmt.Errorf("write ns=2;s=Apply failed: %w", status)
	for _, o := range []handshake.Outcome{handshake.Transient, handshake.Persistent} {
		t.Run(o.String(), func(t *testing.T) {
			var err error = &outcomeError{Outcome: o, Err: fault}
			var got *statusFault
			if !errors.As(err, &got) || got != status {
				t.Errorf("errors.As(%q) = %v, want the wrapped status", err, got)
			}
		})
	}
}

// statusFault stands in for a binding's typed status error.
type statusFault struct{ code string }

func (f *statusFault) Error() string { return f.code }
