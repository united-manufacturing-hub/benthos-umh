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
	"sync/atomic"

	"github.com/gopcua/opcua/ua"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// cutHook closes the client's connection when it touches the node, on a read
// or a write. On a write the value is never stored, and the client cannot
// tell whether the write landed.
//
// Cut closes the socket from inside the hook, so the caller's request returns
// while the hook is still running and anything the hook writes after the cut
// can be read before it is written. hits increments first, so it is written
// before the client can be released; done is signalled last, so a scenario
// that waits on it reads a counter the hook has finished writing.
//
// The autoreconnect spec and the handshake fault scenarios both use it, which
// is why it sits in a file of its own rather than beside either of them: it
// carries a happens-before contract, and a second copy would drift from it
// silently.
func cutHook() (b faultopcua.Behavior, hits *atomic.Int64, done <-chan struct{}) {
	var n atomic.Int64
	finished := make(chan struct{}, 1)
	finish := func() {
		select {
		case finished <- struct{}{}:
		default:
		}
	}
	return faultopcua.Behavior{
		Read: func(c *faultopcua.Conn) *ua.DataValue {
			n.Add(1)
			c.Cut()
			finish()
			return faultopcua.Status(ua.StatusBadConnectionClosed)
		},
		Write: func(c *faultopcua.Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
			n.Add(1)
			c.Cut()
			finish()
			return ua.StatusBadConnectionClosed, true
		},
	}, &n, finished
}
