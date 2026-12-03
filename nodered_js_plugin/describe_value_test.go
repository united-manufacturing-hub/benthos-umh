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

package nodered_js_plugin

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestDescribeValue(t *testing.T) {
	cyclic := map[string]any{"a": 1}
	cyclic["self"] = cyclic
	cyclicList := []any{1}
	cyclicList = append(cyclicList, nil)
	cyclicList[1] = cyclicList

	for name, v := range map[string]any{
		"cyclic map":   cyclic,
		"cyclic slice": cyclicList,
		"huge string":  strings.Repeat("ä", 10*maxDescribedValueLen),
		"huge slice":   make([]any, 100*maxDescribedValueLen),
	} {
		got := describeValue(v)
		if len(got) > maxDescribedValueLen+len("...") || !strings.HasSuffix(got, "...") {
			t.Errorf("%s: want at most %d bytes ending in ..., got %d: %q", name, maxDescribedValueLen, len(got), got)
		}
		if !utf8.ValidString(got) {
			t.Errorf("%s: cut inside a rune: %q", name, got)
		}
	}

	small := map[string]any{"payload": map[string]any{"ok": int64(2)}, "meta": "x", "list": []any{true, nil, 1.5}}
	if got, want := describeValue(small), `{"list":[true,null,1.5],"meta":"x","payload":{"ok":2}}`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
