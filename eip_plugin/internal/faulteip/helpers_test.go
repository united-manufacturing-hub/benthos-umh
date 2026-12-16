// Copyright 2026 UMH Systems GmbH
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

package faulteip_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/danomagnum/gologix"
	"github.com/onsi/ginkgo/v2"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// A client's tests rest on what this server reports, so this package's tests
// pin each claim the package doc makes about it.

// A Ginkgo spec builds its server with GinkgoT(), so the interface New takes
// must be one GinkgoT() satisfies, beside *testing.T.
var (
	_ faulteip.TB = (*testing.T)(nil)
	_ faulteip.TB = ginkgo.FullGinkgoTInterface(nil)
)

const (
	// within bounds how long the server may take to see something the
	// client already did. A loopback FIN arrives in microseconds; the rest is
	// slack for a loaded CI runner under -race.
	within = 2 * time.Second
	// openFor is an absence window: how long a socket that must stay open is
	// watched.
	openFor = 200 * time.Millisecond
	// socketTimeout is the client's socket timeout, short so a fault that
	// never answers costs little.
	socketTimeout = 300 * time.Millisecond

	cmdRegister     = 0x65
	cmdUnRegister   = 0x66
	cmdSendRRData   = 0x6F
	cmdSendUnitData = 0x70

	serviceForwardOpen     = 0x54
	serviceLargeFwdOpen    = 0x5B
	serviceUnconnectedSend = 0x52
	serviceReadTag         = 0x4C
	serviceGetAttrSingle   = 0x0E

	// the common packet format item ids, Vol. 2 Table 2-6.3
	itemNull             = 0x0000
	itemConnectedAddress = 0x00A1
	itemConnectedData    = 0x00B1
	itemUnconnectedData  = 0x00B2

	// probeContext marks the probe request, so its reply cannot be taken for
	// a reply to anything sent before it.
	probeContext = 0x600D600D600D600D
)

// The statuses the tests refuse a Forward Open with: general statuses from
// Vol. 1 Table B-1.1, extended statuses from Table 3-5.29.
const (
	statusConnectionFailure   byte = 0x01
	statusServiceNotSupported byte = 0x08

	extConnectionInUse       uint16 = 0x0100 // or duplicate Forward Open
	extInvalidConnectionSize uint16 = 0x0109
	extMiscellaneous         uint16 = 0x031C

	// maxConnectionSize is the additional status word after
	// extInvalidConnectionSize: the largest connection size, in bytes, the
	// target supports. Table 3-5.29 requires it on a Large Forward Open.
	maxConnectionSize uint16 = 0x01F8

	// Remaining path sizes, in 16-bit words: none, and the 3 the customer's
	// controller sends with extMiscellaneous.
	noRemainingPath       byte = 0
	customerRemainingPath byte = 3
)

func newClient(t *testing.T, srv *faulteip.Server) *gologix.Client {
	t.Helper()

	path, err := gologix.ParsePath("1,0")
	if err != nil {
		t.Fatalf("could not set the test up: %v", err)
	}

	client := gologix.NewClient(srv.Host())
	client.Controller = gologix.Controller{IpAddress: srv.Host(), Port: srv.Port(), Path: path}
	client.Logger = slog.New(slog.DiscardHandler)
	client.SocketTimeout = socketTimeout

	return client
}

func onlyConn(t *testing.T, srv *faulteip.Server) *faulteip.Conn {
	t.Helper()

	conns := srv.Conns()
	if len(conns) != 1 {
		t.Fatalf("could not set the test up: got %d connections, want 1", len(conns))
	}

	return conns[0]
}

func closedWithin(ch <-chan struct{}, d time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(d):
		return false
	}
}

// heldWithin polls the kernel witness until it reports want sockets or d
// passes, and returns the last count. Off Linux it skips the test.
func heldWithin(t *testing.T, srv *faulteip.Server, want int, d time.Duration) int {
	t.Helper()

	deadline := time.Now().Add(d)
	for {
		n, err := srv.ClientSockets()
		if errors.Is(err, faulteip.ErrNoKernelWitness) {
			t.Skip(err)
		}
		if err != nil {
			t.Fatalf("could not set the test up: %v", err)
		}
		if n == want || time.Now().After(deadline) {
			return n
		}
		time.Sleep(time.Millisecond)
	}
}

// dialRegistered opens a raw socket and registers a session on it.
func dialRegistered(t *testing.T, srv *faulteip.Server) net.Conn {
	t.Helper()

	conn, _ := dialSession(t, srv)

	return conn
}

// dialSession opens a raw socket, registers a session on it, and returns the
// socket and the session handle.
func dialSession(t *testing.T, srv *faulteip.Server) (net.Conn, uint32) {
	t.Helper()

	conn, err := net.Dial("tcp", net.JoinHostPort(srv.Host(), strconv.Itoa(int(srv.Port()))))
	if err != nil {
		t.Fatalf("could not set the test up: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	sendCommand(t, conn, cmdRegister, []byte{0x01, 0x00, 0x00, 0x00})
	reply, _, ok := readReply(conn, within)
	if !ok {
		t.Fatal("could not set the test up: no RegisterSession reply")
	}
	if reply.handle == 0 {
		t.Fatal("could not set the test up: RegisterSession reply carries session handle 0")
	}

	return conn, reply.handle
}

// request is an encapsulation header and body, written as is.
type request struct {
	cmd     uint16
	handle  uint32
	status  uint32
	context uint64
	options uint32
	body    []byte
}

func send(t *testing.T, conn net.Conn, r request) {
	t.Helper()

	hdr := make([]byte, 24)
	binary.LittleEndian.PutUint16(hdr[0:], r.cmd)
	binary.LittleEndian.PutUint16(hdr[2:], uint16(len(r.body)))
	binary.LittleEndian.PutUint32(hdr[4:], r.handle)
	binary.LittleEndian.PutUint32(hdr[8:], r.status)
	binary.LittleEndian.PutUint64(hdr[12:], r.context)
	binary.LittleEndian.PutUint32(hdr[20:], r.options)
	_, err := conn.Write(slices.Concat(hdr, r.body))
	if err != nil {
		t.Fatalf("could not set the test up: %v", err)
	}
}

func sendCommand(t *testing.T, conn net.Conn, cmd uint16, body []byte) {
	t.Helper()

	send(t, conn, request{cmd: cmd, body: body})
}

// replyHeader is the part of a reply header the tests check.
type replyHeader struct {
	cmd     uint16
	handle  uint32
	status  uint32
	context uint64
	options uint32
}

// readReply reads one reply within d. ok is false when none arrived, or the
// socket closed, within d.
func readReply(conn net.Conn, d time.Duration) (replyHeader, []byte, bool) {
	_ = conn.SetReadDeadline(time.Now().Add(d))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()

	hdr := make([]byte, 24)
	_, err := io.ReadFull(conn, hdr)
	if err != nil {
		return replyHeader{}, nil, false
	}
	body := make([]byte, binary.LittleEndian.Uint16(hdr[2:]))
	_, err = io.ReadFull(conn, body)
	if err != nil {
		return replyHeader{}, nil, false
	}

	return replyHeader{
		cmd:     binary.LittleEndian.Uint16(hdr[0:]),
		handle:  binary.LittleEndian.Uint32(hdr[4:]),
		status:  binary.LittleEndian.Uint32(hdr[8:]),
		context: binary.LittleEndian.Uint64(hdr[12:]),
		options: binary.LittleEndian.Uint32(hdr[20:]),
	}, body, true
}

func waitForConn(t *testing.T, srv *faulteip.Server) *faulteip.Conn {
	t.Helper()

	deadline := time.Now().Add(within)
	for len(srv.Conns()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("could not set the test up: the server never accepted the connection")
		}
		time.Sleep(time.Millisecond)
	}

	return onlyConn(t, srv)
}

// fakeTB is a TB that records Errorf and Fatalf instead of stopping the
// test, so a test can check what the server reported.
type fakeTB struct {
	errors   strings.Builder
	fatal    strings.Builder
	cleanups []func()
}

func (f *fakeTB) Helper()                           {}
func (f *fakeTB) Cleanup(fn func())                 { f.cleanups = append(f.cleanups, fn) }
func (f *fakeTB) Errorf(format string, args ...any) { fmt.Fprintf(&f.errors, format, args...) }
func (f *fakeTB) Fatalf(format string, args ...any) { fmt.Fprintf(&f.fatal, format, args...) }

// runCleanups runs the registered cleanups, last first. A second call runs
// none, so a test may run them early and also register runCleanups with
// t.Cleanup.
func (f *fakeTB) runCleanups() {
	cleanups := f.cleanups
	f.cleanups = nil
	for _, fn := range slices.Backward(cleanups) {
		fn()
	}
}

// newFakeTB returns a fakeTB whose cleanups run when t ends, after which t
// fails if the server reported an error through Errorf. Arming failures go
// to Fatalf, which the test checks itself.
func newFakeTB(t *testing.T) *fakeTB {
	tb := &fakeTB{}
	t.Cleanup(func() {
		tb.runCleanups()
		if tb.errors.Len() > 0 {
			t.Errorf("the server reported an error: %s", tb.errors.String())
		}
	})

	return tb
}

// lastTriad is what [faulteip.Conn.LastForwardOpenTriad] reports.
func lastTriad(c *faulteip.Conn) triad {
	serial, vendor, originator := c.LastForwardOpenTriad()

	return triad{serial: serial, vendor: vendor, originator: originator}
}

// expectCleanupReports runs tb's cleanups and fails the test unless the
// cleanup New registered reported an error containing want, so a test that
// forgets to check Err still fails.
func expectCleanupReports(t *testing.T, tb *fakeTB, want string) {
	t.Helper()

	tb.runCleanups()
	if !strings.Contains(tb.errors.String(), want) {
		t.Fatalf("the cleanup did not fail the test with the server's error; Errorf got %q", tb.errors.String())
	}
}

func dialRaw(srv *faulteip.Server) (net.Conn, error) {
	return net.Dial("tcp", net.JoinHostPort(srv.Host(), strconv.Itoa(int(srv.Port()))))
}

// expectProbeIsNextReply sends a request the server answers, with
// probeContext, and fails the test unless the next reply on conn answers it.
// TCP keeps the replies in order, so a reply to anything sent before the
// probe would arrive first.
func expectProbeIsNextReply(t *testing.T, conn net.Conn, handle uint32) {
	t.Helper()

	// a four-byte request of service 0x00, which the server does not serve
	probe := rrCIP(make([]byte, 4))
	send(t, conn, request{cmd: cmdSendRRData, handle: handle, context: probeContext, body: probe})
	reply, _, ok := readReply(conn, within)
	if !ok {
		t.Fatal("no reply to the probe")
	}
	if reply.cmd != cmdSendRRData || reply.context != probeContext {
		t.Fatalf("next reply has command 0x%02X and context 0x%016X, want the probe's 0x%02X and 0x%016X",
			reply.cmd, reply.context, cmdSendRRData, uint64(probeContext))
	}
}

// triad is the connection triad a Forward Open request carries: its
// connection serial number, vendor id and originator serial number. They
// sit at the same offsets in both variants, relative to the service byte at
// +16, +18 and +20, because the only wire difference between the variants,
// the network connection parameters, sits after them.
type triad struct {
	serial     uint16
	vendor     uint16
	originator uint32
}

// connectionManagerPath is the 2-word request path to the Connection
// Manager that gologix sends: class 0x06, instance 0x01.
var connectionManagerPath = []byte{0x20, 0x06, 0x24, 0x01}

// forwardOpenCIP is the CIP part of a Forward Open (service 0x54) or Large
// Forward Open (0x5B) request with T->O network connection id to and
// connection triad tr. It builds the Table 3-5.16 fields up to the T->O RPI,
// all zero except the T->O id and the triad; the server reads nothing past
// +18 after the path. The connection triad ends at +24, so a request cut
// shorter leaves the request without one.
func forwardOpenCIP(service byte, to uint32, tr triad) []byte {
	return forwardOpenCIPWithPath(service, connectionManagerPath, to, tr)
}

// forwardOpenCIPWithPath is forwardOpenCIP with the given request path, an
// even number of bytes. Every field after the path moves with its length.
func forwardOpenCIPWithPath(service byte, path []byte, to uint32, tr triad) []byte {
	base := 2 + len(path)
	cip := make([]byte, base+30)
	cip[0] = service
	cip[1] = byte(len(path) / 2)
	copy(cip[2:], path)
	// priority/time tick, time-out ticks, the O->T id, then these
	binary.LittleEndian.PutUint32(cip[base+6:], to)
	binary.LittleEndian.PutUint16(cip[base+10:], tr.serial)
	binary.LittleEndian.PutUint16(cip[base+12:], tr.vendor)
	binary.LittleEndian.PutUint32(cip[base+14:], tr.originator)

	return cip
}

// forwardOpen is a SendRRData body that carries a Forward Open (service 0x54)
// or Large Forward Open (0x5B) with T->O network connection id to and
// connection triad tr, as forwardOpenCIP builds it.
func forwardOpen(service byte, to uint32, tr triad) []byte {
	return rrCIP(forwardOpenCIP(service, to, tr))
}

// forwardOpenWithPath is the Forward Open request forwardOpen builds with
// a connection path behind its fixed fields: a size in words, then the
// path's bytes, the last field of the request. The fixed fields differ by
// variant — the Large one's network connection parameters are four bytes
// longer — so the variant decides where the size byte sits.
func forwardOpenWithPath(service byte, to uint32, tr triad, path []byte) []byte {
	const fixedStandard = 42
	const fixedLarge = 46
	fixed := fixedStandard
	if service == serviceLargeFwdOpen {
		fixed = fixedLarge
	}

	cip := make([]byte, fixed+len(path))
	cip[0] = service
	copy(cip[1:], []byte{0x02, 0x20, 0x06, 0x24, 0x01}) // path to the Connection Manager
	binary.LittleEndian.PutUint32(cip[12:], to)
	binary.LittleEndian.PutUint16(cip[16:], tr.serial)
	binary.LittleEndian.PutUint16(cip[18:], tr.vendor)
	binary.LittleEndian.PutUint32(cip[20:], tr.originator)
	cip[fixed-1] = byte(len(path) / 2)
	copy(cip[fixed:], path)

	return cpf(0x0000, nil, 0x00B2, cip)
}

// forwardOpenWithRequestPath is forwardOpenWithPath with the given request
// path, an even number of bytes, where that one hardcodes gologix's 2 words.
// Every field after the request path moves with its length, the connection
// path included.
func forwardOpenWithRequestPath(service byte, to uint32, tr triad, reqPath []byte, connPath []byte) []byte {
	fieldBytes := 36 // the bytes between the request path and the connection path
	if service == serviceLargeFwdOpen {
		fieldBytes = 40 // the Large variant's network connection parameters are 4 bytes longer
	}
	base := 2 + len(reqPath)
	cip := make([]byte, base+fieldBytes+len(connPath))
	cip[0] = service
	cip[1] = byte(len(reqPath) / 2)
	copy(cip[2:], reqPath)
	// priority/time tick, time-out ticks, the O->T id, then these
	binary.LittleEndian.PutUint32(cip[base+6:], to)
	binary.LittleEndian.PutUint16(cip[base+10:], tr.serial)
	binary.LittleEndian.PutUint16(cip[base+12:], tr.vendor)
	binary.LittleEndian.PutUint32(cip[base+14:], tr.originator)
	cip[base+fieldBytes-1] = byte(len(connPath) / 2)
	copy(cip[base+fieldBytes:], connPath)

	return cpf(0x0000, nil, 0x00B2, cip)
}

// forwardOpenOfLength is the Forward Open request forwardOpen builds, cut
// to a CIP part of exactly size bytes starting at the service byte.
func forwardOpenOfLength(service byte, to uint32, tr triad, size int) []byte {
	return rrCIP(forwardOpenCIP(service, to, tr)[:size])
}

// unitData is a SendUnitData body that sends service on the CIP connection
// with O->T network connection id ot.
func unitData(ot uint32, service byte) []byte {
	id := binary.LittleEndian.AppendUint32(nil, ot)

	return cpf(itemConnectedAddress, id, itemConnectedData, []byte{0x01, 0x00, service, 0x00})
}

// rrCIP is the SendRRData body that carries the CIP message cip, request or
// reply.
func rrCIP(cip []byte) []byte {
	return cpf(itemNull, nil, itemUnconnectedData, cip)
}

// cpf is a common packet format body with an address item and a data item.
func cpf(addrType uint16, addr []byte, dataType uint16, data []byte) []byte {
	// interface handle, timeout, then the item count
	out := binary.LittleEndian.AppendUint32(nil, 0)
	out = binary.LittleEndian.AppendUint16(out, 0)
	out = binary.LittleEndian.AppendUint16(out, 2)
	out = binary.LittleEndian.AppendUint16(out, addrType)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(addr)))
	out = append(out, addr...)
	out = binary.LittleEndian.AppendUint16(out, dataType)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(data)))

	return append(out, data...)
}

// openCIP sends a Forward Open with T->O id to and returns the O->T and T->O
// ids the reply carries, failing the test unless the reply accepts the
// connection.
func openCIP(t *testing.T, conn net.Conn, handle uint32, service byte, to uint32) (uint32, uint32) {
	t.Helper()

	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: forwardOpen(service, to, triad{})})
	reply, body, ok := readReply(conn, within)
	// the CIP reply starts after the two item headers: service, reserved,
	// general status, size of additional status, then the O->T and T->O ids
	const cip = 16
	if !ok || reply.status != 0 || len(body) < cip+12 || body[cip] != service|0x80 || body[cip+2] != 0 {
		t.Fatalf("could not set the test up: Forward Open 0x%02X: reply ok = %v, status 0x%04X, body % X; want an accepted Forward Open",
			service, ok, reply.status, body)
	}

	return binary.LittleEndian.Uint32(body[cip+4:]), binary.LittleEndian.Uint32(body[cip+8:])
}
