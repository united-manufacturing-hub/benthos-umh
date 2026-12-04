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
	"sync/atomic"
	"time"

	"github.com/gopcua/opcua/server"
	"github.com/gopcua/opcua/ua"
)

// A Behavior is how one node answers. A nil hook answers like an honest
// server, so Behavior{} is an honest node and a misbehaving node sets only
// the side it misbehaves on.
//
// A hook runs on the server's service loop, which serves one request at a
// time, so a hook that blocks holds up every later request from every client.
// A hook that means to block should select on [Server.Done] as well, or the
// server cannot close.
type Behavior struct {
	// Read answers a read of the node's value. A nil result answers with
	// the value the node really holds, so a Read that misbehaves only
	// sometimes returns nil the rest of the time. Build the result with
	// [Status] or [Reading].
	Read func(c *Conn) *ua.DataValue

	// Write answers a write of the node's value. handled true answers the
	// client with code and stores nothing; handled false stores the value
	// as an honest server would and ignores code.
	Write func(c *Conn, v *ua.DataValue) (code ua.StatusCode, handled bool)
}

// A Conn is the client connection whose request a hook is answering. It is
// the one thing a hook can reach that lives below the services, because a
// session drop is a TCP close and no status code can produce one.
type Conn struct {
	ns   *faultNamespace
	port int

	// cut records that this request's connection is gone, so the server
	// serves nothing more of the request it arrived in.
	cut atomic.Bool
}

// Cut closes the socket underneath this client and reports how many
// connections it closed. The rest of the request it was called from is
// answered BadConnectionClosed, and the hooks of its remaining nodes do not
// run.
//
// A Cut that closed nothing fails the test. A hook that cuts has recorded a
// misbehaviour, and a cut that closed no socket did not perform it, which
// reads to the client exactly like a server that answered rudely. While the
// server is closing the proxy is already gone, and a cut that closes nothing
// is expected.
func (c *Conn) Cut() int {
	c.cut.Store(true)
	closed := c.ns.onDrop(c.port)
	if closed == 0 && !c.ns.isClosed() {
		c.ns.report("faultopcua: Cut closed nothing on port %d, so the hook recorded a session drop it did not perform; "+
			"the connection was already gone: an earlier Cut in the same request, or a hook driven with no client behind it", c.port)
	}
	return closed
}

// Status is a read answer carrying a status and no value, which is how a
// machine refuses a read.
func Status(code ua.StatusCode) *ua.DataValue {
	return &ua.DataValue{
		EncodingMask:    ua.DataValueServerTimestamp | ua.DataValueStatusCode,
		ServerTimestamp: time.Now(),
		Status:          code,
	}
}

// Reading is a read answer carrying v, which is how a machine answers with a
// value other than the one it holds. It panics on a type OPC UA has no
// variant for, and a hook's panic fails the test.
func Reading(v any) *ua.DataValue { return server.DataValueFromValue(v) }
