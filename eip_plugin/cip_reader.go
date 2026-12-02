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

package eip_plugin

import (
	"errors"
	"net"

	"github.com/danomagnum/gologix"
)

// NOTE: Abstraction for the CIP calls so we can potentially mock them
// possibly add some more calls here later on. The gologix.Client implements this
// interface for our main functionality.
type CIPReader interface {
	Connect() error
	Disconnect() error
	// needed because gologix rejects calls that do not match its connection state
	Connected() bool
	Read(tag string, data any) error
	GetAttrSingle(cls gologix.CIPClass, inst gologix.CIPInstance, attr gologix.CIPAttribute) (*gologix.CIPItem, error)
}

// gologixClient wraps a gologix.Client so that a failed Connect releases
// its socket. gologix keeps the socket and the old session handle after a
// failed Connect, which leaks one session on the PLC per retry (ENG-8436).
// Calls on a gologixClient must not run concurrently: a Connect refused
// because another is in progress would close that call's socket.
type gologixClient struct {
	*gologix.Client
}

// Connect connects the client and closes the socket a failed attempt leaves
// open. Before a new session it clears the previous session's handle, which
// gologix would otherwise send in the RegisterSession request: Volume 2,
// Table 2-4.7, p. 2-12, gives that field as 0, and the handle is "generated
// by the target" (§2-3.4, p. 2-6).
func (c gologixClient) Connect() error {
	// a connected client keeps its live session's handle
	if !c.Connected() {
		c.SessionHandle = 0
	}

	err := c.Client.Connect()
	if err == nil || c.Connected() || dialFailed(err) {
		// nothing to release: the connection works, a Connect refused
		// because the client is already connected must not close the live
		// socket, and a failed dial left no socket
		return err
	}

	// DebugCloseConn is gologix's only public way to close the socket
	c.DebugCloseConn()

	return err
}

// dialFailed reports whether err is gologix's dial error, after which the
// client has no socket and DebugCloseConn would dereference nil.
func dialFailed(err error) bool {
	var opErr *net.OpError

	return errors.As(err, &opErr) && opErr.Op == "dial"
}
