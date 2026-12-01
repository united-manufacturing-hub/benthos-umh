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

package faultopcua

import (
	"strconv"
	"sync"
	"testing"

	"github.com/gopcua/opcua/ua"
)

// TestAttribute_NodeClassReadsDoNotRace pins that two reads of a node's
// NodeClass at once do not race. gopcua rewrites the stored NodeClass from
// uint32 to int32 on the first read, so that read writes the node. A client
// read and a monitored-item read can arrive together.
func TestAttribute_NodeClassReadsDoNotRace(t *testing.T) {
	srv := New(t)
	for i := range 20 {
		v := srv.AddVariable("Fresh"+strconv.Itoa(i), int32(1))
		var wg sync.WaitGroup
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = srv.ns.Attribute(v.id, ua.AttributeIDNodeClass)
			}()
		}
		wg.Wait()
	}
}
