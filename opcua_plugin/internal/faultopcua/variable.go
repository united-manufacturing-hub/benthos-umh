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
	"fmt"
	"sync/atomic"

	"github.com/gopcua/opcua/ua"
)

// A Variable is one node on the server, and the handle a fault is armed
// against. A handle rather than a name means there is no name to mistype.
type Variable struct {
	ns   *faultNamespace
	id   *ua.NodeID
	name string

	reads  atomic.Int64
	writes atomic.Int64
}

// ID is the node's full identifier, the form a client config carries, e.g.
// ns=2;s=Setpoint.
func (v *Variable) ID() string {
	return fmt.Sprintf("ns=%d;s=%s", v.id.Namespace(), v.name)
}

// Value is what the machine currently holds: after AcceptWriteNeverApply, the
// client believes the write landed and Value still answers the old value. It
// reads the node directly rather than through the Read service, so it answers
// even while a fault is holding the service loop.
func (v *Variable) Value() any {
	dv := v.ns.attribute(v.id, ua.AttributeIDValue)
	if dv == nil || dv.Value == nil {
		return nil
	}
	return dv.Value.Value()
}

// Reads reports how many reads of the node's value reached the server,
// including those a fault then refused, stalled or dropped.
func (v *Variable) Reads() int { return int(v.reads.Load()) }

// Writes reports how many writes of the node's value reached the server,
// including those a fault then refused, stalled or dropped.
func (v *Variable) Writes() int { return int(v.writes.Load()) }

// sawRead and sawWrite are called for each value read or write that reaches
// the node, before any fault acts on it. A write-through's own read-back is
// not counted.
func (v *Variable) sawRead()  { v.reads.Add(1) }
func (v *Variable) sawWrite() { v.writes.Add(1) }
