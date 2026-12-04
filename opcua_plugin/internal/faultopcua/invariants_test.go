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
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gopcua/opcua/ua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// fakeTB is a TB that keeps what the server reported instead of failing, so a
// spec can assert that the server refused something. Its Fatalf returns, which
// a real one does not, so the calls below say what the package answers in that
// case rather than relying on the call never coming back.
type fakeTB struct {
	mu       sync.Mutex
	errors   []string
	fatals   []string
	cleanups []func()
}

func (f *fakeTB) Helper() {}

func (f *fakeTB) Cleanup(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleanups = append(f.cleanups, fn)
}

func (f *fakeTB) Errorf(format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errors = append(f.errors, fmt.Sprintf(format, args...))
}

func (f *fakeTB) Fatalf(format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fatals = append(f.fatals, fmt.Sprintf(format, args...))
}

func (f *fakeTB) reported() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.errors...)
}

func (f *fakeTB) refusals() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.fatals...)
}

// newFakeTB hands back a recorder whose cleanups run when the spec ends.
func newFakeTB() *fakeTB {
	f := &fakeTB{}
	DeferCleanup(func() {
		f.mu.Lock()
		cleanups := append([]func(){}, f.cleanups...)
		f.mu.Unlock()
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	})
	return f
}

var _ = Describe("what the server refuses to let a spec do", func() {
	// Planting a Behavior in the wrong namespace is silent: the node it
	// names lives on the other server, so the hook sits here answering
	// nothing while the spec reads as if a machine were misbehaving.
	It("refuses a Variable that belongs to another server", func() {
		fake := newFakeTB()
		owner := faultopcua.New(fake)
		other := faultopcua.New(fake)
		v := owner.AddVariable("Setpoint", int32(7))

		other.Behave(v, faultopcua.Behavior{
			Read: func(_ *faultopcua.Conn) *ua.DataValue { return faultopcua.Status(ua.StatusBadInternalError) },
		})

		Expect(fake.refusals()).To(ContainElement(ContainSubstring("was not added by this Server")))
	})

	// gopcua replaces the map entry for a repeated node ID and leaves the
	// first node in its list, so two handles alias one node: the first
	// handle's Writes stays at zero forever while its Value still answers.
	It("refuses a second variable of the same name", func() {
		fake := newFakeTB()
		srv := faultopcua.New(fake)
		first := srv.AddVariable("Setpoint", int32(1))

		second := srv.AddVariable("Setpoint", int32(2))

		Expect(fake.refusals()).To(ContainElement(ContainSubstring("is already a node on this server")))
		Expect(second).To(BeIdenticalTo(first), "the second call handed back a handle that would count nothing")
	})

	// This is the property that keeps "a hook proved it misbehaved" rather
	// than only "a hook ran". The second cut has nothing left to close, and
	// a cut that closed nothing is a session drop nobody performed.
	It("refuses a cut that closed nothing", func() {
		fake := newFakeTB()
		srv := faultopcua.New(fake)
		v := srv.AddVariable("Doomed", int32(1))
		var first, second atomic.Int64
		second.Store(-1)
		srv.Behave(v, faultopcua.Behavior{
			Write: func(c *faultopcua.Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
				first.Store(int64(c.Cut()))
				second.Store(int64(c.Cut()))
				return ua.StatusBadConnectionClosed, true
			},
		})
		Expect(srv.Start(context.Background())).To(Succeed())
		client := connectClient(srv)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = writeWithContext(ctx, client, nodeID(v), int32(4200))

		Eventually(second.Load, "5s").Should(BeNumerically(">=", 0), "the hook never cut twice, so this spec proved nothing")
		Expect(first.Load()).To(Equal(int64(1)), "the first cut closed nothing, so the second proves nothing")
		Expect(second.Load()).To(BeZero())
		Expect(fake.reported()).To(ContainElement(ContainSubstring("closed nothing")))
		Expect(srv.Cuts()).To(Equal(1), "a cut that closed nothing was counted as evidence")
	})

	// A hook is test code running on one of the server's goroutines, where
	// an unrecovered panic takes the whole binary with it and the spec that
	// caused it is never named. Reading panics on a type OPC UA has no
	// variant for, which is the way into this that costs nothing to write.
	It("fails the spec when a hook panics, and keeps serving", func() {
		fake := newFakeTB()
		srv := faultopcua.New(fake)
		v := srv.AddVariable("Setpoint", int32(7))
		srv.Behave(v, faultopcua.Behavior{
			Read: func(_ *faultopcua.Conn) *ua.DataValue { return faultopcua.Reading(uint(7)) },
		})
		Expect(srv.Start(context.Background())).To(Succeed())
		client := connectClient(srv)

		// The hook answered nothing, so the honest value stands and the
		// server is still there to answer it.
		Expect(readValue(client, nodeID(v))).To(Equal(int32(7)))
		Expect(fake.reported()).To(ContainElement(ContainSubstring("hook panicked")))
	})
})
