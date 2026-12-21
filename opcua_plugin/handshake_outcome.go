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
	"strings"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// An outcomeError is a run that did not deliver, as an error: build it from a
// handshake.Result whose Outcome is not Delivered. Its text starts with "handshake ended
// transient:" or "handshake ended persistent:", because a flow sees only the
// text and routes by that prefix. An outcome this package does not know reads
// as persistent, the conservative side, and so does Delivered, which is not a
// failure and has no outcomeError of its own.
//
// Callers read Outcome for the class. errors.Is and errors.As reach the
// wrapped faults, Err and CleanupErr, and so do not name the class: a
// Transient outcomeError whose fault is marked handshake.ErrPersistent still
// matches errors.Is(err, handshake.ErrPersistent).
type outcomeError struct {
	Outcome    handshake.Outcome
	Err        error // handshake.Result.Err
	CleanupErr error // handshake.Result.CleanupErr
}

// Error renders the outcome, the fault and, when there is one, the cleanup
// that did not finish.
func (e *outcomeError) Error() string {
	var b strings.Builder
	switch e.Outcome {
	case handshake.Transient, handshake.Persistent:
		b.WriteString("handshake ended " + e.Outcome.String() + ": ")
	default:
		b.WriteString("handshake ended persistent: unknown outcome " + e.Outcome.String() + ": ")
	}
	if e.Err != nil {
		b.WriteString(e.Err.Error())
	} else {
		b.WriteString("no error recorded")
	}
	if e.CleanupErr != nil {
		b.WriteString("; the machine's state is unknown: ")
		b.WriteString(e.CleanupErr.Error())
	}
	return b.String()
}

// Unwrap returns Err and CleanupErr, so errors.Is and errors.As reach the
// binding's own errors through either.
func (e *outcomeError) Unwrap() []error {
	errs := make([]error, 0, 2)
	for _, err := range []error{e.Err, e.CleanupErr} {
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}
