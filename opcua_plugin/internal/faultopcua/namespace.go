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
	"net"
	"sync"
	"time"

	"github.com/gopcua/opcua/id"
	"github.com/gopcua/opcua/server"
	"github.com/gopcua/opcua/ua"
	"github.com/gopcua/opcua/uasc"
)

// The type IDs of the services the server answers with its own handlers.
const (
	idReadRequest         = id.ReadRequest_Encoding_DefaultBinary
	idWriteRequest        = id.WriteRequest_Encoding_DefaultBinary
	idPublishRequest      = id.PublishRequest_Encoding_DefaultBinary
	idGetEndpointsRequest = id.GetEndpointsRequest_Encoding_DefaultBinary
	idFindServersRequest  = id.FindServersRequest_Encoding_DefaultBinary
)

// noConnection is the port of a read or write that no client connection
// carries, such as gopcua reading a node for a monitored item.
const noConnection = 0

// faultNamespace sits in front of gopcua's namespace, so a read or a write of
// a node's value meets that node's Behavior before it reaches the node.
type faultNamespace struct {
	*server.NodeNameSpace

	// t receives the failures the server reports from its own goroutines.
	t TB

	// stored guards the nodes' attributes. gopcua v0.9.1 stores a value
	// without a lock, and a node is read from the service loop, from
	// gopcua's monitored-item goroutines and from Variable.Value. release
	// takes it, so no value is stored once the server is closing. Still
	// there in v0.9.4; ENG-8551.
	stored sync.RWMutex

	mu        sync.Mutex
	behaviors map[string]Behavior  // keyed by the node's StringID; one per node
	vars      map[string]*Variable // keyed by the node's StringID; one per node

	// closed is closed by release when the server closes: it is what
	// Server.Done hands a blocking hook, and the handlers serve nothing
	// more once it is closed.
	closed    chan struct{}
	closeOnce sync.Once

	// onDrop cuts the connection that arrived on port and reports how many
	// sockets it closed. New always sets it.
	onDrop func(port int) int
}

// Attribute is the read side for a read that no client request carries:
// gopcua calls it from its own goroutine to answer a monitored item. A hook
// is never reached here, so a monitored item is answered honestly.
func (ns *faultNamespace) Attribute(id *ua.NodeID, attr ua.AttributeID) *ua.DataValue {
	return ns.attribute(id, attr)
}

// SetAttribute is the write side for a write that no client request carries.
// As on the read side, no hook is reached.
func (ns *faultNamespace) SetAttribute(id *ua.NodeID, attr ua.AttributeID, val *ua.DataValue) ua.StatusCode {
	return ns.store(id, attr, val)
}

// read answers one node of a read. A hook applies to the value attribute
// only, because a client also reads other attributes while it connects, and
// a refusal on those would fail the connect.
func (ns *faultNamespace) read(c *Conn, id *ua.NodeID, attr ua.AttributeID) *ua.DataValue {
	if attr != ua.AttributeIDValue {
		return ns.attribute(id, attr)
	}
	hook := ns.behaviorFor(id).Read
	if hook == nil {
		return ns.attribute(id, attr)
	}
	if dv := ns.hookRead(c, hook); dv != nil {
		return dv
	}
	return ns.attribute(id, attr)
}

// write answers one node of a write. The write is counted on the node's
// handle first, hooked or not, so Writes reports what reached the machine
// rather than what the machine did with it.
func (ns *faultNamespace) write(c *Conn, id *ua.NodeID, attr ua.AttributeID, val *ua.DataValue) ua.StatusCode {
	if attr != ua.AttributeIDValue {
		return ns.store(id, attr, val)
	}
	if v := ns.varFor(id); v != nil {
		v.sawWrite()
	}
	if hook := ns.behaviorFor(id).Write; hook != nil {
		if code, handled := ns.hookWrite(c, hook, val); handled {
			return code
		}
	}
	return ns.store(id, attr, val)
}

// hookRead and hookWrite run a hook under a recover, so a panic in test code
// on one of the server's goroutines fails the test instead of killing the
// binary. A hook that panicked has answered nothing, so the honest answer
// stands.
func (ns *faultNamespace) hookRead(c *Conn, hook func(*Conn) *ua.DataValue) *ua.DataValue {
	defer ns.recoverHook("Read")
	return hook(c)
}

func (ns *faultNamespace) hookWrite(c *Conn, hook func(*Conn, *ua.DataValue) (ua.StatusCode, bool), val *ua.DataValue) (ua.StatusCode, bool) {
	defer ns.recoverHook("Write")
	return hook(c, val)
}

func (ns *faultNamespace) recoverHook(side string) {
	if r := recover(); r != nil {
		ns.report("faultopcua: the %s hook panicked: %v", side, r)
	}
}

// attribute reads a node's attribute from gopcua's namespace. A NodeClass
// read takes the lock exclusively, because gopcua v0.9.1 rewrites the stored
// NodeClass from uint32 to int32 when it reads it, through a result that
// aliases the node's own DataValue. Still there in v0.9.4; ENG-8550.
func (ns *faultNamespace) attribute(id *ua.NodeID, attr ua.AttributeID) *ua.DataValue {
	if attr == ua.AttributeIDNodeClass {
		ns.stored.Lock()
		defer ns.stored.Unlock()
	} else {
		ns.stored.RLock()
		defer ns.stored.RUnlock()
	}
	return ns.NodeNameSpace.Attribute(id, attr)
}

// store does what gopcua's NodeNameSpace.SetAttribute does, but stores the
// value under the lock and notifies the subscribers after releasing it,
// because the notification reads the node back through attribute.
func (ns *faultNamespace) store(id *ua.NodeID, attr ua.AttributeID, val *ua.DataValue) ua.StatusCode {
	n := ns.Node(id)
	if n == nil {
		return ua.StatusBadNodeIDUnknown
	}
	if code := ns.set(n, attr, val); code != ua.StatusOK {
		return code
	}
	ns.ChangeNotification(id)
	select {
	case ns.ExternalNotification <- id:
	default:
	}
	return ua.StatusOK
}

// set stores one attribute under the lock. Once the server is closing it
// stores nothing and answers BadServerHalted, so a write a hook held until
// Close does not land. The check and the store are one critical section, and
// release closes under the same lock: Done unblocks a hook, it does not
// license a write.
func (ns *faultNamespace) set(n *server.Node, attr ua.AttributeID, val *ua.DataValue) ua.StatusCode {
	ns.stored.Lock()
	defer ns.stored.Unlock()
	switch {
	case ns.isClosed():
		return ua.StatusBadServerHalted
	case !n.Access(ua.AccessLevelTypeCurrentWrite):
		return ua.StatusBadUserAccessDenied
	case n.SetAttribute(attr, val) != nil:
		return ua.StatusBadAttributeIDInvalid
	default:
		return ua.StatusOK
	}
}

// release lets go of every hook waiting on Done. It closes under stored, so a
// store either lands before it or sees the server closing. Calling it again
// does nothing.
func (ns *faultNamespace) release() {
	ns.stored.Lock()
	defer ns.stored.Unlock()
	ns.closeOnce.Do(func() { close(ns.closed) })
}

// isClosed reports whether the server has begun to close.
func (ns *faultNamespace) isClosed() bool {
	select {
	case <-ns.closed:
		return true
	default:
		return false
	}
}

// serveRead and serveWrite are the server's Read and Write service handlers.
// They do what gopcua's do, and also carry the connection the request arrived
// on, which gopcua's namespace interface cannot. Once a hook has cut that
// connection or the server is closing, the remaining nodes are answered by
// stopped and their hooks do not run.
func (s *Server) serveRead(sc *uasc.SecureChannel, r ua.Request, _ uint32) (ua.Response, error) {
	req, ok := r.(*ua.ReadRequest)
	if !ok {
		return nil, ua.StatusBadRequestTypeInvalid
	}
	c := &Conn{ns: s.ns, port: portOf(sc)}
	results := make([]*ua.DataValue, len(req.NodesToRead))
	for i, n := range req.NodesToRead {
		results[i] = s.readNode(c, n)
	}
	return &ua.ReadResponse{
		ResponseHeader: responseHeader(req.RequestHeader.RequestHandle, ua.StatusOK),
		Results:        results,
	}, nil
}

func (s *Server) serveWrite(sc *uasc.SecureChannel, r ua.Request, _ uint32) (ua.Response, error) {
	req, ok := r.(*ua.WriteRequest)
	if !ok {
		return nil, ua.StatusBadRequestTypeInvalid
	}
	c := &Conn{ns: s.ns, port: portOf(sc)}
	results := make([]ua.StatusCode, len(req.NodesToWrite))
	for i, n := range req.NodesToWrite {
		results[i] = s.writeNode(c, n)
	}
	return &ua.WriteResponse{
		ResponseHeader:  responseHeader(req.RequestHeader.RequestHandle, ua.StatusOK),
		Results:         results,
		DiagnosticInfos: []*ua.DiagnosticInfo{},
	}, nil
}

// readNode answers one node of a Read request.
func (s *Server) readNode(c *Conn, n *ua.ReadValueID) *ua.DataValue {
	if code, stop := s.stopped(c); stop {
		return Status(code)
	}
	if n.NodeID == nil {
		return Status(ua.StatusBadNodeIDUnknown)
	}
	if s.isOurs(n.NodeID) {
		return s.ns.read(c, n.NodeID, n.AttributeID)
	}
	ns, err := s.srv.Namespace(int(n.NodeID.Namespace()))
	if err != nil {
		return Status(ua.StatusBad)
	}
	return ns.Attribute(n.NodeID, n.AttributeID)
}

// writeNode answers one node of a Write request.
func (s *Server) writeNode(c *Conn, n *ua.WriteValue) ua.StatusCode {
	if code, stop := s.stopped(c); stop {
		return code
	}
	if n.NodeID == nil {
		return ua.StatusBadNodeIDUnknown
	}
	if s.isOurs(n.NodeID) {
		return s.ns.write(c, n.NodeID, n.AttributeID, n.Value)
	}
	ns, err := s.srv.Namespace(int(n.NodeID.Namespace()))
	if err != nil {
		return ua.StatusBadNodeIDUnknown
	}
	return ns.SetAttribute(n.NodeID, n.AttributeID, n.Value)
}

// stopped reports whether the rest of a request goes unserved, and the status
// each remaining node gets: BadConnectionClosed once a hook has cut the
// connection, BadServerHalted once the server is closing.
func (s *Server) stopped(c *Conn) (ua.StatusCode, bool) {
	switch {
	case c.cut.Load():
		return ua.StatusBadConnectionClosed, true
	case s.ns.isClosed():
		return ua.StatusBadServerHalted, true
	default:
		return ua.StatusGood, false
	}
}

// isOurs reports whether a node lives in the fault namespace.
func (s *Server) isOurs(id *ua.NodeID) bool {
	return id != nil && id.Namespace() == s.ns.ID()
}

// portOf is the port a secure channel's TCP connection comes from. Every
// client connects through the proxy, so that is the port the proxy dialed
// the server on.
func portOf(sc *uasc.SecureChannel) int {
	if sc == nil {
		return noConnection
	}
	if tcp, ok := sc.RemoteAddr().(*net.TCPAddr); ok {
		return tcp.Port
	}
	return noConnection
}

// responseHeader builds a response header the way gopcua's handlers do.
func responseHeader(reqID uint32, statusCode ua.StatusCode) *ua.ResponseHeader {
	return &ua.ResponseHeader{
		Timestamp:          time.Now(),
		RequestHandle:      reqID,
		ServiceResult:      statusCode,
		ServiceDiagnostics: &ua.DiagnosticInfo{},
		StringTable:        []string{},
		AdditionalHeader:   ua.NewExtensionObject(nil),
	}
}

// report fails the test from one of the server's goroutines. GinkgoT's Errorf
// panics after recording the failure, which would crash the test binary on a
// goroutine that is not the spec's, so the panic is recovered as
// GinkgoRecover would.
func (ns *faultNamespace) report(format string, args ...any) {
	defer func() { _ = recover() }()
	ns.t.Errorf(format, args...)
}

// behaviorFor is the Behavior of a node, or the honest one. The id is one
// the request handlers have already matched against this namespace, so it is
// never nil.
func (ns *faultNamespace) behaviorFor(id *ua.NodeID) Behavior {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	return ns.behaviors[id.StringID()]
}

// varFor finds the handle of one of our nodes. As in behaviorFor, the id has
// already been matched against this namespace.
func (ns *faultNamespace) varFor(id *ua.NodeID) *Variable {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	return ns.vars[id.StringID()]
}
