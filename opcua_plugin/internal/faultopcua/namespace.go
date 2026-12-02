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

// faultKind names one way a machine can misbehave. It is unexported because
// the API arms faults through methods, not kinds.
type faultKind uint8

const (
	faultAcceptWriteNeverApply faultKind = iota
	faultRefuseWrite
	faultRefuseRead
	faultRefuseReadFor
	faultFlapValue
	faultAnswerLate
	faultNeverAnswer
	faultDropSession
	faultRaiseFlagLate
)

// The type IDs of the services the server answers with its own handlers.
const (
	idReadRequest         = id.ReadRequest_Encoding_DefaultBinary
	idWriteRequest        = id.WriteRequest_Encoding_DefaultBinary
	idGetEndpointsRequest = id.GetEndpointsRequest_Encoding_DefaultBinary
	idFindServersRequest  = id.FindServersRequest_Encoding_DefaultBinary
)

// noConnection is the port of a read or write that no client connection
// carries, such as gopcua reading a node for a monitored item.
const noConnection = 0

// faultNamespace sits in front of gopcua's namespace, so a read or a write
// meets an armed fault before it reaches the node. It is the only place a
// fault kind is interpreted.
type faultNamespace struct {
	*server.NodeNameSpace

	// t receives the failures a fault reports from the server's goroutines.
	t TB

	// stored guards the nodes' attributes. gopcua stores a value without a
	// lock, and a node is read from the service loop, from gopcua's
	// monitored-item goroutines and from Variable.Value. release takes it,
	// so no value is stored once the server is closing.
	stored sync.RWMutex

	mu     sync.Mutex
	faults map[string]*Fault // keyed by the node's StringID; one per node
	vars   map[string]*Variable

	// writingThrough counts the write-throughs in progress per node. A
	// write-through notifies the node's subscribers, and the notification
	// reads the node back through Attribute; that read must not meet the
	// node's fault or count as a client read.
	writingThrough map[string]int

	// closed is closed by release when the server closes: hold lets go of
	// the requests NeverAnswer and AnswerLate are holding, and the handlers
	// stop serving.
	closed    chan struct{}
	closeOnce sync.Once

	// onDrop cuts the connection that arrived on port and reports how many
	// sockets it closed. New always sets it.
	onDrop func(port int) int
}

// caller is one read or write request as the namespace sees it: the port of
// the connection it arrived on, so DropSession cuts that client and no other,
// and whether a DropSession has cut that connection. A read or write that no
// client request carries has port noConnection.
type caller struct {
	port    int
	dropped bool
}

// statusValue is a read result that carries only a status.
func statusValue(code ua.StatusCode) *ua.DataValue {
	return &ua.DataValue{
		EncodingMask:    ua.DataValueServerTimestamp | ua.DataValueStatusCode,
		ServerTimestamp: time.Now(),
		Status:          code,
	}
}

// Attribute is the read side for a read that no client request carries:
// gopcua calls it from its own goroutine to answer a monitored item.
func (ns *faultNamespace) Attribute(id *ua.NodeID, attr ua.AttributeID) *ua.DataValue {
	return ns.read(&caller{port: noConnection}, id, attr)
}

// read answers one node of a read. Faults and counters apply to the value
// attribute only, because a client also reads other attributes while it
// connects, and a fault on those would fail the connect.
func (ns *faultNamespace) read(c *caller, id *ua.NodeID, attr ua.AttributeID) *ua.DataValue {
	if attr != ua.AttributeIDValue || ns.isWritingThrough(id) {
		return ns.attribute(id, attr)
	}
	if v := ns.varFor(id); v != nil {
		v.sawRead()
	}
	f, armed := ns.faultFor(id)
	if !armed {
		return ns.attribute(id, attr)
	}
	switch f.kind {
	case faultDropSession:
		f.tookEffect()
		ns.drop(c, f)
		return statusValue(ua.StatusBadConnectionClosed)
	case faultRefuseRead:
		f.tookEffect()
		return statusValue(f.status)
	case faultAnswerLate:
		f.tookEffect()
		ns.hold(f, time.After(f.delay))
		return ns.attribute(id, attr)
	case faultNeverAnswer:
		f.tookEffect()
		ns.hold(f, nil)
		return statusValue(ua.StatusBadServerHalted)
	case faultFlapValue:
		f.tookEffect()
		if f.toggle() {
			return server.DataValueFromValue(f.served)
		}
		return ns.attribute(id, attr)
	case faultRefuseReadFor:
		// Only until f.after has passed since arming.
		if time.Since(f.armedAt) < f.after {
			f.tookEffect()
			return statusValue(f.status)
		}
		return ns.attribute(id, attr)
	case faultRaiseFlagLate:
		// Only until f.after has passed since arming.
		if time.Since(f.armedAt) < f.after {
			f.tookEffect()
			return server.DataValueFromValue(f.served)
		}
		return ns.attribute(id, attr)
	default: // a write-side fault
		return ns.attribute(id, attr)
	}
}

// SetAttribute is the write side for a write that no client request carries.
func (ns *faultNamespace) SetAttribute(id *ua.NodeID, attr ua.AttributeID, val *ua.DataValue) ua.StatusCode {
	return ns.write(&caller{port: noConnection}, id, attr, val)
}

// write answers one node of a write. A node with no fault armed is written
// through to gopcua's namespace. As on the read side, faults and counters
// apply to the value attribute only.
func (ns *faultNamespace) write(c *caller, id *ua.NodeID, attr ua.AttributeID, val *ua.DataValue) ua.StatusCode {
	if attr != ua.AttributeIDValue {
		return ns.store(id, attr, val)
	}
	if v := ns.varFor(id); v != nil {
		v.sawWrite()
	}
	f, armed := ns.faultFor(id)
	if !armed {
		return ns.writeThrough(id, attr, val)
	}
	switch f.kind {
	case faultDropSession:
		// The value is never stored, and the client cannot tell whether
		// the write landed.
		f.tookEffect()
		ns.drop(c, f)
		return ua.StatusBadConnectionClosed
	case faultRefuseWrite:
		f.tookEffect()
		return f.status
	case faultAcceptWriteNeverApply:
		f.tookEffect()
		return ua.StatusOK
	case faultAnswerLate:
		f.tookEffect()
		ns.hold(f, time.After(f.delay))
		return ns.writeThrough(id, attr, val)
	case faultNeverAnswer:
		f.tookEffect()
		ns.hold(f, nil)
		return ua.StatusBadServerHalted
	default: // a read-side fault
		return ns.writeThrough(id, attr, val)
	}
}

// writeThrough stores the value while marking the node as being written
// through, so the subscribers' read-back skips the node's fault and read
// counter. The mark is per node, so any other read of the node during the
// write-through skips them too.
func (ns *faultNamespace) writeThrough(id *ua.NodeID, attr ua.AttributeID, val *ua.DataValue) ua.StatusCode {
	key := id.StringID()
	ns.mu.Lock()
	ns.writingThrough[key]++
	ns.mu.Unlock()
	defer func() {
		ns.mu.Lock()
		ns.writingThrough[key]--
		ns.mu.Unlock()
	}()
	return ns.store(id, attr, val)
}

// attribute reads a node's attribute from gopcua's namespace. A NodeClass
// read takes the lock exclusively, because gopcua rewrites the stored
// NodeClass from uint32 to int32 when it reads it.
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
// stores nothing and answers BadServerHalted, so a write a fault held until
// Close does not land.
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

// isWritingThrough reports whether a write-through of the node is in progress.
func (ns *faultNamespace) isWritingThrough(id *ua.NodeID) bool {
	if id == nil {
		return false
	}
	ns.mu.Lock()
	defer ns.mu.Unlock()
	return ns.writingThrough[id.StringID()] > 0
}

// hold blocks until done fires, the fault is disarmed, or the server closes.
// A nil done holds until one of the other two.
func (ns *faultNamespace) hold(f *Fault, done <-chan time.Time) {
	select {
	case <-done:
	case <-f.disarmed:
	case <-ns.closed:
	}
}

// release lets go of every held request. It closes under stored, so a store
// either lands before it or sees the server closing. Calling it again does
// nothing.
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
// They do what gopcua's do, and also tell the namespace which connection the
// request arrived on, which gopcua's namespace interface cannot carry. Once
// a DropSession has cut that connection or the server is closing, the
// remaining nodes are answered by stopped.
func (s *Server) serveRead(sc *uasc.SecureChannel, r ua.Request, _ uint32) (ua.Response, error) {
	req, ok := r.(*ua.ReadRequest)
	if !ok {
		return nil, ua.StatusBadRequestTypeInvalid
	}
	c := &caller{port: portOf(sc)}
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
	c := &caller{port: portOf(sc)}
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
func (s *Server) readNode(c *caller, n *ua.ReadValueID) *ua.DataValue {
	if code, stop := s.stopped(c); stop {
		return statusValue(code)
	}
	if s.isOurs(n.NodeID) {
		return s.ns.read(c, n.NodeID, n.AttributeID)
	}
	ns, err := s.srv.Namespace(int(n.NodeID.Namespace()))
	if err != nil {
		return statusValue(ua.StatusBad)
	}
	return ns.Attribute(n.NodeID, n.AttributeID)
}

// writeNode answers one node of a Write request.
func (s *Server) writeNode(c *caller, n *ua.WriteValue) ua.StatusCode {
	if code, stop := s.stopped(c); stop {
		return code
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
// each remaining node gets: BadConnectionClosed once a DropSession has cut the
// connection, BadServerHalted once the server is closing.
func (s *Server) stopped(c *caller) (ua.StatusCode, bool) {
	switch {
	case c.dropped:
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

// drop cuts the caller's connection and marks it dropped, so the handler
// serves nothing more of the request.
//
// A drop that cuts nothing fails the test, because the fault has already
// recorded a firing. A read gopcua makes for a monitored item has no
// connection, so DropSession firing on one fails the test. While the server
// is closing, the proxy is already shut down and a drop that cuts nothing is
// expected.
func (ns *faultNamespace) drop(c *caller, f *Fault) {
	c.dropped = true
	if cut := ns.onDrop(c.port); cut == 0 && !ns.isClosed() {
		ns.report("faultopcua: DropSession: fired on %q with no connection to cut (port %d), so it recorded a firing it did not perform; "+
			"arm DropSession on a node the client reads or writes, not one it only monitors", f.node, c.port)
	}
}

// report fails the test from one of the server's goroutines. GinkgoT's
// Errorf panics after recording the failure, which would crash the test
// binary on a goroutine that is not the spec's, so the panic is recovered
// as GinkgoRecover would.
func (ns *faultNamespace) report(format string, args ...any) {
	defer func() { _ = recover() }()
	ns.t.Errorf(format, args...)
}

// faultFor finds the fault armed against a node, if any.
func (ns *faultNamespace) faultFor(id *ua.NodeID) (*Fault, bool) {
	if id == nil {
		return nil, false
	}
	ns.mu.Lock()
	defer ns.mu.Unlock()
	f, ok := ns.faults[id.StringID()]
	return f, ok
}

// varFor finds the handle of one of our nodes.
func (ns *faultNamespace) varFor(id *ua.NodeID) *Variable {
	if id == nil {
		return nil
	}
	ns.mu.Lock()
	defer ns.mu.Unlock()
	return ns.vars[id.StringID()]
}
