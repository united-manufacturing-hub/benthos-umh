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

package tag_processor_plugin_test

import (
	"strings"
	"testing"
)

// The payload read-back, on exactly the inputs that can tell its halves
// apart. contract_pin_test.go pins one half: a missing payload key gets the
// incoming payload back. This file pins the other: a payload key that is
// PRESENT with a null/undefined value does NOT get the incoming payload back —
// the fallback fires on a missing key, not on a null value.
//
// `delete msg.payload; return msg` is the sharpest of the three: the
// returned object IS the map the script was bound to, with its payload key
// deleted through the engine, so the fallback's `jsMsg["payload"]` read
// finds nothing either.
//
// The three "<nil>" cases pin a known defect, not the intended behavior:
// ENG-8619 (A Tag Processor script that returns a null payload writes the
// string "<nil>" to the UNS). The fix for that ticket changes this test on
// purpose.
func TestThePayloadFallbackDistinguishesAMissingKeyFromANullValue(t *testing.T) {
	required := "msg.meta.location_path = \"a.b\"; msg.meta.data_contract = \"_raw\"; msg.meta.tag_name = \"t\";\n"
	for _, tc := range []struct {
		code string
		want string // what the final "value" field carries
	}{
		// Missing key: the incoming payload comes back.
		{`return {meta: msg.meta};`, `"{\"v\":1}"`},
		// Present-but-null: NOT the incoming payload. The message survives;
		// the final value is the string rendering of a nil payload — the
		// ENG-8619 defect, pinned until that ticket fixes it.
		{`return {payload: null, meta: msg.meta};`, "<nil>"},
		{`return {payload: undefined, meta: msg.meta};`, "<nil>"},
		{`delete msg.payload; return msg;`, "<nil>"},
	} {
		out := runDefaults(t, required+tc.code, 1)
		if len(out) != 1 {
			t.Errorf("%q: want 1 message, got %d: %v", tc.code, len(out), out)
			continue
		}
		if !strings.Contains(out[0].payload, `"value":"`+tc.want+`"`) && !strings.Contains(out[0].payload, `"value":`+tc.want) {
			t.Errorf("%q: final value changed: want %q, got %q", tc.code, tc.want, out[0].payload)
		}
	}
}
