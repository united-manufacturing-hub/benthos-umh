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

package faultopcua_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gopcua/opcua"
	"github.com/gopcua/opcua/ua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

func TestFaultOPCUA(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "faultopcua Suite")
}

// A spec builds its server with GinkgoT(), so the interface New takes must be
// one GinkgoT() satisfies, beside *testing.T.
var (
	_ faultopcua.TB = (*testing.T)(nil)
	_ faultopcua.TB = FullGinkgoTInterface(nil)
)

// startServer brings up a server holding one node, connects a real gopcua
// client to it, and registers the teardown for both.
func startServer(node string, value any) (*faultopcua.Server, *opcua.Client, *faultopcua.Variable) {
	GinkgoHelper()
	srv := faultopcua.New(GinkgoT())
	v := srv.AddVariable(node, value)
	Expect(srv.Start(context.Background())).To(Succeed())
	return srv, connectClient(srv), v
}

// connectClient connects a real gopcua client to the server's endpoint.
func connectClient(srv *faultopcua.Server) *opcua.Client {
	GinkgoHelper()
	// AutoReconnect off, for two reasons. A dropped session during a
	// handshake is the thing under test, and a client that quietly rebuilt
	// it would hide the misbehaviour. And gopcua's reconnect monitor races
	// its own Close -- Dial writes c.conn at client.go:617 while Close reads
	// it at :664, unguarded -- which this package's cut spec reproduces
	// under -race every time. That is gopcua's defect, tracked as ENG-8156,
	// and a caller cannot work around it except by not starting the monitor.
	client, err := opcua.NewClient(srv.Endpoint(),
		opcua.SecurityMode(ua.MessageSecurityModeNone),
		opcua.AutoReconnect(false))
	Expect(err).NotTo(HaveOccurred())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	Expect(client.Connect(ctx)).To(Succeed())
	// Order matters, and LIFO makes it the opposite of how it reads. These
	// run last-registered-first, so the server closes BEFORE the client.
	// gopcua's server handles every request in one loop, so a hook holding
	// that loop also holds the client's CloseSession, and the client then
	// waits out its 10s default RequestTimeout. New already registered its
	// own Close; the copy registered here runs first, and New's runs again
	// afterwards, which Close tolerates.
	DeferCleanup(func() { _ = client.Close(context.Background()) })
	DeferCleanup(func() { _ = srv.Close() })
	return client
}

// holdRead is a Read hook that holds the service loop until the server
// closes, which is the release contract every blocking hook has to keep: a
// hook that does not select on Done cannot be let go, and the server never
// closes. One copy, because a copy that drifts makes its spec test the wrong
// thing silently.
//
// entered receives once a read has reached the hook. released is closed only
// after Done has let the hook go, so a spec can tell a read that was held
// from one that was never held: correct code closes it at Close, and a hook
// that did not hold would close it the moment the read arrived.
func holdRead(srv *faultopcua.Server) (hook func(*faultopcua.Conn) *ua.DataValue, entered <-chan struct{}, released <-chan struct{}) {
	in := make(chan struct{}, 1)
	out := make(chan struct{})
	var once sync.Once
	return func(_ *faultopcua.Conn) *ua.DataValue {
		select {
		case in <- struct{}{}:
		default:
		}
		<-srv.Done()
		once.Do(func() { close(out) })
		return faultopcua.Status(ua.StatusBadServerHalted)
	}, in, out
}

// nodeID parses the handle's identifier into the form the client's requests
// carry. The handle produces the string, so a spec never assembles one by
// hand.
func nodeID(v *faultopcua.Variable) *ua.NodeID {
	GinkgoHelper()
	id, err := ua.ParseNodeID(v.ID())
	Expect(err).NotTo(HaveOccurred())
	return id
}

func writeValue(c *opcua.Client, id *ua.NodeID, value any) ua.StatusCode {
	GinkgoHelper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := writeWithContext(ctx, c, id, value)
	Expect(err).NotTo(HaveOccurred())
	Expect(resp.Results).To(HaveLen(1))
	return resp.Results[0]
}

func writeWithContext(ctx context.Context, c *opcua.Client, id *ua.NodeID, value any) (*ua.WriteResponse, error) {
	v, err := ua.NewVariant(value)
	if err != nil {
		return nil, err
	}
	return c.Write(ctx, &ua.WriteRequest{
		NodesToWrite: []*ua.WriteValue{{
			NodeID:      id,
			AttributeID: ua.AttributeIDValue,
			Value:       &ua.DataValue{EncodingMask: ua.DataValueValue, Value: v},
		}},
	})
}

func readValue(c *opcua.Client, id *ua.NodeID) any {
	GinkgoHelper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := readWithContext(ctx, c, id)
	Expect(err).NotTo(HaveOccurred())
	Expect(resp.Results).To(HaveLen(1))
	Expect(resp.Results[0].Status).To(Equal(ua.StatusOK))
	return resp.Results[0].Value.Value()
}

// readStatus reads a node and returns the status the machine answered with,
// rather than failing on a refusal the way readValue does.
func readStatus(c *opcua.Client, id *ua.NodeID) ua.StatusCode {
	GinkgoHelper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := readWithContext(ctx, c, id)
	Expect(err).NotTo(HaveOccurred())
	Expect(resp.Results).To(HaveLen(1))
	return resp.Results[0].Status
}

// readWithContext reads under the caller's own deadline and hands back
// whatever happened, because these specs are usually about the failure.
func readWithContext(ctx context.Context, c *opcua.Client, id *ua.NodeID) (*ua.ReadResponse, error) {
	return c.Read(ctx, &ua.ReadRequest{
		NodesToRead: []*ua.ReadValueID{{NodeID: id, AttributeID: ua.AttributeIDValue}},
	})
}

// Describe("the control") is the spec this package needs before any
// misbehaviour spec can mean anything. With every node honest, a write lands
// and the read-back returns what was written. A misbehaviour spec is only
// evidence if this one is green beside it: when both go red, the server
// underneath is broken, not the code under test.
var _ = Describe("an honest server", func() {
	It("applies a write, and manufactures no cut evidence out of its own teardown", func() {
		srv, client, v := startServer("Setpoint", int32(0))
		id := nodeID(v)

		Expect(readValue(client, id)).To(Equal(int32(0)))
		Expect(writeValue(client, id, int32(4200))).To(Equal(ua.StatusOK))
		Expect(readValue(client, id)).To(Equal(int32(4200)))
		// The server-side truth agrees with the client's half.
		Expect(v.Value()).To(Equal(int32(4200)))
		Expect(v.Writes()).To(BeNumerically(">=", 1), "the write never reached the node, so this spec proved nothing")
		Expect(srv.Dials()).To(Equal(1))
		Expect(srv.Cuts()).To(BeZero())

		// A shutdown with the client still connected is not a session drop.
		Expect(srv.Close()).To(Succeed())
		Expect(srv.Cuts()).To(BeZero(), "shutting the server down counted a cut: a shutdown is not a session drop")
	})
})
