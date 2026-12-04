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

// Package faultopcua runs a real OPC UA server whose nodes can be told to
// misbehave.
//
// Everything hard about talking to a machine is the machine behaving badly, and
// the simulators answer correctly by design. opc-plc accepts a write and applies
// it, answers every read, and never drops a session, so a client that handles
// none of those faults passes against it exactly as well as one that handles all
// of them. This package is the instrument beside that control: opc-plc green and
// faultopcua red is a statement about our code.
//
// A test builds a server with [New], gives it nodes with [Server.AddVariable],
// hands one node a [Behavior] with [Server.Behave], runs its client against
// [Server.Endpoint], and asserts two things: what the client did, and that the
// hook took effect. The second assertion is not optional. A hook that silently
// failed to run reads exactly like a machine the client handled.
//
// The witness for the second assertion is the test's own counter, and where it
// sits decides what it means. Increment it as the hook's first statement, on
// every path through the hook, before any branch that decides how to answer. A
// counter that only increments where the node misbehaves says the branch was
// reached, not that the node misbehaved: a hook whose condition stopped being
// true still runs, still answers honestly, and still leaves that counter at
// zero -- which reads as "the hook never ran" when the truth is "the hook ran
// and did nothing".
//
// A [Conn.Cut] hook sharpens that: the cut closes the client's socket from
// inside the hook, so the caller's read or write returns while the hook is
// still running, and a counter the hook writes after the cut can be read
// before it is written. Record what you need before the cut, or have the hook
// signal a channel as its last statement and wait on that before asserting.
// [Server.Cuts] needs neither: the proxy holds its cut lock across the whole
// cut and Cuts waits on that lock.
//
// A [Behavior] is two optional hooks, one per side. A nil hook, and a Read hook
// that returns nil, answer the way an honest server would, so Behavior{} is an
// honest node and a hook that misbehaves only sometimes returns nil the rest of
// the time. The hook is where the policy lives: a status with [Status], another
// value with [Reading], a sleep, a block on [Server.Done], a [Conn.Cut].
//
// # Example
//
// A machine that accepts a write and never applies it. The client is told the
// write landed; the read-back and the server-side value say otherwise, and the
// hook's own counter proves the hook, not luck, is why:
//
//	func TestWriteIsVerified(t *testing.T) {
//		srv := faultopcua.New(t) // Close is registered with t.Cleanup
//		setpoint := srv.AddVariable("Setpoint", int32(7))
//		var accepted atomic.Int64
//		srv.Behave(setpoint, faultopcua.Behavior{
//			Write: func(_ *faultopcua.Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
//				accepted.Add(1)
//				return ua.StatusOK, true // answered Good, stored nothing
//			},
//		})
//		if err := srv.Start(context.Background()); err != nil {
//			t.Fatal(err)
//		}
//
//		client, err := opcua.NewClient(srv.Endpoint(),
//			opcua.SecurityMode(ua.MessageSecurityModeNone),
//			opcua.AutoReconnect(false))
//		if err != nil {
//			t.Fatal(err)
//		}
//		if err := client.Connect(context.Background()); err != nil {
//			t.Fatal(err)
//		}
//		// Cleanups run last-registered-first, so the server closes before
//		// the client, as "One service loop" below asks. New's own Close
//		// runs again afterwards, which Close tolerates.
//		t.Cleanup(func() { _ = client.Close(context.Background()) })
//		t.Cleanup(func() { _ = srv.Close() })
//
//		// ... run the code under test against setpoint.ID() with client ...
//
//		if got := setpoint.Value(); got != int32(7) {
//			t.Errorf("the machine holds %v, want the original 7", got)
//		}
//		if setpoint.Writes() == 0 || accepted.Load() == 0 {
//			t.Error("the write never met the hook, so this test proved nothing")
//		}
//	}
//
// # One service loop
//
// gopcua's server handles every service request in a single loop, so a hook
// that blocks holds up every later request from every client, not only the node
// it is set on. Three consequences worth knowing before writing a scenario:
//
// A scenario cannot block on one node and expect another node to answer
// meanwhile. It will not.
//
// A hook that blocks should select on [Server.Done] as well, or the server
// cannot close. Being released that way is not permission to store: a write
// let go by Close is answered BadServerHalted and its value does not land.
//
// Close the server before the client. Closing the client first sends a
// CloseSession that queues behind the blocked hook, and the client then waits
// out gopcua's 10s default RequestTimeout.
//
// # Hooks do not reach subscription values
//
// gopcua answers a monitored item from its own goroutine, with no client
// request behind it. That read goes to the node directly, so a monitored item
// sees the value the node really holds however the node's Read hook answers a
// Read service call. A scenario about a client that subscribes needs the
// node's stored value changed, not a Read hook.
//
// It is not a general OPC UA server. It implements what a misbehaving machine
// needs and nothing more, and nobody should point a plant at it.
package faultopcua
