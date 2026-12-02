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

package faultopcua_test

import (
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/gopcua/opcua/ua"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// armCaseEnv selects one arm case in a child run of this same test binary.
// The arm methods refuse what they cannot arm by failing the test, and a
// refusal nobody can observe is not a refusal, so each case runs in a
// subprocess and the parent asserts the child died with the refusal message.
const armCaseEnv = "FAULTOPCUA_ARM_CASE"

// TestArming_RefusesWhatItCannotArm pins the guards against arming a fault
// whose parameter makes it meaningless:
//
//   - RefuseWrite (and RefuseRead, which shares the parameter) armed with a
//     Good status would answer the machine's honest answer while recording a
//     firing and reporting fired.
//   - RaiseFlagLate and RefuseReadFor with no wait would be over before they
//     were armed: they would never take effect and would read exactly like a
//     fault that never injected.
//   - AnswerLate with no delay would answer on time while reporting that it
//     answered late.
//
// A node also holds only one fault at a time, and a fault is armed on the
// server the node belongs to.
//
// An arm method cannot be called without the value it needs, and cannot be
// called with a value that makes the fault meaningless.
func TestArming_RefusesWhatItCannotArm(t *testing.T) {
	cases := []struct {
		name string
		want string // a fragment of the refusal message, not the method name:
		//      the fallback "was accepted" message names the method too, and
		//      a guard removed by a mutation must not slip past on it
		run func(t *testing.T)
	}{
		{"RefuseWrite with the zero status", "status must not be Good", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Setpoint", int32(7))
			srv.RefuseWrite(v, ua.StatusOK)
		}},
		{"RefuseWrite with the other Good status", "status must not be Good", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Setpoint", int32(7))
			srv.RefuseWrite(v, ua.StatusGood)
		}},
		{"RefuseRead with a Good status", "status must not be Good", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Flag", true)
			srv.RefuseRead(v, ua.StatusOK)
		}},
		{"RefuseReadFor with a Good status", "status must not be Good", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Level", int32(42))
			srv.RefuseReadFor(v, ua.StatusOK, time.Second)
		}},
		{"RefuseReadFor with no wait at all", "after must be positive", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Level", int32(42))
			srv.RefuseReadFor(v, ua.StatusBadWaitingForInitialData, 0)
		}},
		{"RaiseFlagLate with no wait at all", "after must be positive", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Loaded", true)
			srv.RaiseFlagLate(v, false, 0)
		}},
		{"RaiseFlagLate with a negative wait", "after must be positive", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Loaded", true)
			srv.RaiseFlagLate(v, false, -time.Second)
		}},
		{"AnswerLate with no delay at all", "delay must be positive", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Flag", true)
			srv.AnswerLate(v, 0)
		}},
		{"AnswerLate with a negative delay", "delay must be positive", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Flag", true)
			srv.AnswerLate(v, -time.Second)
		}},
		// Replacing a fault silently would leave the first *Fault in the
		// caller's hand, never firing again, with Fired() answering false and
		// no diagnostic.
		{"arming a second fault on a node that already has one", "\"Setpoint\" already has RefuseWrite armed", func(t *testing.T) {
			srv := faultopcua.New(t)
			v := srv.AddVariable("Setpoint", int32(7))
			srv.RefuseWrite(v, ua.StatusBadInternalError)
			srv.FlapValue(v, false)
		}},
		// A Variable armed on another server would put the fault in the
		// other server's namespace and report its failures to this test.
		{"arming a node that belongs to another server", "the Variable was not added by this Server", func(t *testing.T) {
			other := faultopcua.New(t)
			v := other.AddVariable("Setpoint", int32(7))
			faultopcua.New(t).FlapValue(v, false)
		}},
	}

	if child, ok := os.LookupEnv(armCaseEnv); ok {
		for _, tc := range cases {
			if tc.name != child {
				continue
			}
			tc.run(t)
			// Only reached if the arm method returned, which it must not.
			t.Fatalf("%s was accepted", child)
			return
		}
		t.Fatalf("unknown arm case %q", child)
		return
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run", "^TestArming_RefusesWhatItCannotArm$", "-test.count=1")
			cmd.Env = append(os.Environ(), armCaseEnv+"="+tc.name)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("arming was accepted: the child ran to completion; output:\n%s", out)
			}
			if !strings.Contains(string(out), tc.want) {
				t.Errorf("the child failed (%v) but not by refusing; output:\n%s", err, out)
			}
		})
	}
}
