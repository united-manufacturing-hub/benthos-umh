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
	"sync/atomic"
	"time"

	"github.com/gopcua/opcua/ua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

var _ = Describe("a node that misbehaves", func() {
	// The client is told the write landed; the read-back and the
	// server-side value say otherwise. This is the state only a read-back
	// finds, which is why a client that writes and walks away is wrong.
	It("accepts a write and keeps the old value", func() {
		srv, client, v := startServer("Setpoint", int32(7))
		var hit atomic.Int64
		srv.Behave(v, faultopcua.Behavior{
			Write: func(_ *faultopcua.Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
				hit.Add(1)
				return ua.StatusOK, true
			},
		})
		id := nodeID(v)

		Expect(writeValue(client, id, int32(4200))).To(Equal(ua.StatusOK))
		Expect(readValue(client, id)).To(Equal(int32(7)))
		Expect(v.Value()).To(Equal(int32(7)))

		Expect(v.Writes()).To(BeNumerically(">=", 1), "the write never reached the node, so this spec proved nothing")
		Expect(hit.Load()).To(BeNumerically(">=", 1), "the hook never ran, so this spec proved nothing")
	})

	// A machine that will not answer a read, the way one does before its
	// first value has arrived from the device.
	It("refuses a read with the status it was given", func() {
		srv, client, v := startServer("Level", int32(42))
		var hit atomic.Int64
		srv.Behave(v, faultopcua.Behavior{
			Read: func(_ *faultopcua.Conn) *ua.DataValue {
				hit.Add(1)
				return faultopcua.Status(ua.StatusBadWaitingForInitialData)
			},
		})

		Expect(readStatus(client, nodeID(v))).To(Equal(ua.StatusBadWaitingForInitialData))
		Expect(hit.Load()).To(BeNumerically(">=", 1), "the hook never ran, so this spec proved nothing")
		// The node itself is untouched: the refusal is an answer, not a
		// change of state.
		Expect(v.Value()).To(Equal(int32(42)))
	})

	// A machine that confirms late rather than never: the flag stays down
	// for a while and then tells the truth. A client that reads once and
	// believes it has seen a second failure.
	//
	// The spec ends the window rather than a clock. What the client has to
	// cope with is the value changing under it, not how many milliseconds
	// it took, and a wall-clock window fails a correct client whenever the
	// spec's own goroutine is the thing that stalls.
	It("serves one value for a while and then the real one", func() {
		srv, client, v := startServer("Loaded", true)
		id := nodeID(v)
		var hit atomic.Int64
		flip := make(chan struct{})
		srv.Behave(v, faultopcua.Behavior{
			Read: func(_ *faultopcua.Conn) *ua.DataValue {
				hit.Add(1)
				select {
				case <-flip:
					return nil // the real value
				default:
					return faultopcua.Reading(false)
				}
			},
		})

		Consistently(func() any { return readValue(client, id) }, 100*time.Millisecond, 20*time.Millisecond).
			Should(BeFalse(), "the flag came up before the machine was ready to raise it")
		close(flip)
		Eventually(func() any { return readValue(client, id) }, "5s", 20*time.Millisecond).
			Should(BeTrue(), "the flag never came up, so the machine is broken rather than slow")
		Expect(hit.Load()).To(BeNumerically(">=", 1), "the hook never ran, so this spec proved nothing")
	})

	// The half-state a client's error handler exists for: the request
	// reached the machine and nothing came back, so only the caller's own
	// clock ends the wait. Close then lets the machine go.
	It("holds a read until the caller gives up, and lets go on Close", func() {
		srv, client, v := startServer("Flag", true)
		hook, entered, released := faultopcua.HoldRead(srv)
		srv.Behave(v, faultopcua.Behavior{Read: hook})

		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		failed := make(chan error, 1)
		go func() {
			defer GinkgoRecover()
			_, err := readWithContext(ctx, client, nodeID(v))
			failed <- err
		}()

		Eventually(entered, "5s").Should(Receive(), "the read never reached the hook, so nothing was held")
		var err error
		Eventually(failed, "5s").Should(Receive(&err))
		// The hook is still holding at the moment the caller gives up.
		// Without this the caller's deadline could have ended a read the
		// machine answered, and the spec would have proved nothing.
		Expect(released).NotTo(BeClosed(),
			"the hook had already let go when the caller gave up, so the deadline ended something other than a held read")
		Expect(err).To(MatchError(context.DeadlineExceeded),
			"the read ended some other way than on the caller's own deadline")

		// Close is what releases the hook. A Close that hung here would
		// mean a blocking hook can wedge the server for good.
		closed := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			_ = srv.Close()
			close(closed)
		}()
		Eventually(closed, "5s").Should(BeClosed(), "Close never returned: the held hook was never released")
	})

	// A cut is the one misbehaviour that lives below the services, so the
	// evidence is a socket that closed, not a status code: Cuts is the
	// witness beside the hook's own record.
	It("cuts the session a write arrived on", func() {
		srv, client, v := startServer("Setpoint", int32(7))
		untouched := srv.AddVariable("Untouched", int32(1))
		var hookRan, closedByCut atomic.Int64
		// cut takes the client's socket down from inside Cut, so the
		// caller's write returns the moment the hook cuts -- before the
		// hook has recorded what the cut closed. hookRan increments
		// first, so it is written before the client is released;
		// cutDone is signalled last, so a spec that waits for it reads
		// a counter the hook has finished writing.
		cutDone := make(chan struct{}, 1)
		srv.Behave(v, faultopcua.Behavior{
			Write: func(c *faultopcua.Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
				hookRan.Add(1)
				closedByCut.Add(int64(c.Cut()))
				select {
				case cutDone <- struct{}{}:
				default:
				}
				return ua.StatusBadConnectionClosed, true
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := writeWithContext(ctx, client, nodeID(v), int32(4200))
		if err == nil {
			// The answer raced the close out of the door; still a failure.
			Expect(resp.Results).To(HaveLen(1))
			Expect(resp.Results[0]).NotTo(Equal(ua.StatusOK),
				"the write reported success from a machine whose session was cut")
		}

		Expect(hookRan.Load()).To(Equal(int64(1)), "the write never reached the hook, so this spec proved nothing")
		Eventually(cutDone, "5s").Should(Receive(), "the hook never finished, so its record of the cut is not yet written")
		Expect(closedByCut.Load()).To(Equal(int64(1)), "the hook never cut anything, so this spec proved nothing")
		Expect(srv.Cuts()).To(Equal(1), "Cuts is the independent witness beside the hook's own record")
		Expect(v.Value()).To(Equal(int32(7)), "the value landed on a write the machine never answered")

		// And the socket is really gone. Everything above is also true of
		// a server that merely answered rudely, and only an operation that
		// cannot complete afterwards separates the two.
		after, cancelAfter := context.WithTimeout(context.Background(), time.Second)
		defer cancelAfter()
		_, err = readWithContext(after, client, nodeID(untouched))
		Expect(err).To(HaveOccurred(), "a read came back over the connection the cut was supposed to close")

		// The cut is also visible from outside the client: a second client
		// that connects afterwards is a second dial.
		fresh := connectClient(srv)
		Expect(readValue(fresh, nodeID(untouched))).To(Equal(int32(1)),
			"the cut broke the server for everyone, not just the cut session")
		Expect(srv.Dials()).To(Equal(2))
	})

	// A machine that dropped the session does not go on serving the rest
	// of the request it dropped. The connection is gone, so a hook further
	// down the batch would misbehave at a client that is no longer there,
	// and on the way out it would cut a socket already closed and report a
	// session drop nobody performed.
	//
	// The request is a real client's, so the connection the first hook
	// cuts is a real one. The client never sees the answer -- cutting
	// takes down the socket the response would have travelled on, which is
	// the point -- so the witness here is the second node's hook: it must
	// not have run.
	It("serves nothing more of a batch a hook has cut", func() {
		srv, client, first := startServer("First", int32(1))
		second := srv.AddVariable("Second", int32(2))
		var firstHits, cutBy, secondHits atomic.Int64
		// Every witness here is written by the server's goroutine, and
		// the client is released from inside Cut, so the read returns
		// while the hook is still running. firstHits increments before
		// the cut and is therefore written before the client can see
		// it; cutBy is written after, so the spec waits for cutDone,
		// which the hook signals last.
		cutDone := make(chan struct{}, 1)
		srv.Behave(first, faultopcua.Behavior{
			Read: func(c *faultopcua.Conn) *ua.DataValue {
				firstHits.Add(1)
				cutBy.Add(int64(c.Cut()))
				select {
				case cutDone <- struct{}{}:
				default:
				}
				return faultopcua.Status(ua.StatusBadConnectionClosed)
			},
		})
		srv.Behave(second, faultopcua.Behavior{
			Read: func(_ *faultopcua.Conn) *ua.DataValue {
				secondHits.Add(1)
				return faultopcua.Status(ua.StatusBadInternalError)
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := client.Read(ctx, &ua.ReadRequest{
			NodesToRead: []*ua.ReadValueID{
				{NodeID: nodeID(first), AttributeID: ua.AttributeIDValue},
				{NodeID: nodeID(second), AttributeID: ua.AttributeIDValue},
			},
			TimestampsToReturn: ua.TimestampsToReturnBoth,
		})

		Expect(err).To(HaveOccurred(), "an answer came back over the connection the cut was supposed to close")
		Expect(firstHits.Load()).To(Equal(int64(1)),
			"the batch never reached the first node's hook, so this spec proved nothing")
		Eventually(cutDone, "5s").Should(Receive(),
			"the first node's hook never finished, so its record of the cut is not yet written")
		Expect(cutBy.Load()).To(Equal(int64(1)), "the first node's hook cut nothing, so this spec proved nothing")
		Expect(srv.Cuts()).To(Equal(1), "the batch was cut more than once")
		// The node after the cut one is decided on the same goroutine
		// the hook just left, so an immediate read of secondHits can
		// find a zero the server is about to overwrite. A window is
		// safe for an absence: a spec goroutine that stalls samples
		// later, which can only catch a violation, never invent one.
		Consistently(secondHits.Load, 100*time.Millisecond, 20*time.Millisecond).Should(BeZero(),
			"the node after the cut one was served, at a client whose socket was already gone")
	})
})
