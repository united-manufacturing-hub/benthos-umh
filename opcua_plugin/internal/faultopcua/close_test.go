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
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// A Ginkgo spec builds its server with GinkgoT(), so the interface New takes
// must be one GinkgoT() satisfies, beside *testing.T.
var (
	_ faultopcua.TB = (*testing.T)(nil)
	_ faultopcua.TB = ginkgo.FullGinkgoTInterface(nil)
)

// gopcuaLoops are the goroutines gopcua's server starts in Start and stops
// only when the context it was started with ends.
var gopcuaLoops = []string{
	"opcua/server.(*Server).monitorConnections",
	"opcua/server.(*Server).acceptAndRegister",
}

// countGopcuaLoops counts the goroutines running one of gopcuaLoops.
func countGopcuaLoops() int {
	count := 0
	for _, g := range goroutines() {
		for _, fn := range gopcuaLoops {
			if strings.Contains(g, fn) {
				count++
				break
			}
		}
	}
	return count
}

// goroutineIn reports whether a goroutine running fn is in state, as the
// header of its stack names it.
func goroutineIn(fn string, state string) bool {
	for _, g := range goroutines() {
		header, _, _ := strings.Cut(g, "\n")
		if strings.Contains(g, fn) && strings.Contains(header, state) {
			return true
		}
	}
	return false
}

// goroutines is the stack of every goroutine, one entry each.
func goroutines() []string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Split(string(buf[:n]), "\n\n")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// TestClose_StopsTheServersGoroutines pins that a closed server leaves nothing
// running. gopcua's server runs its accept and service loops until the context
// handed to Start ends, and its own Close does not end it, so a server that
// did not cancel that context would leave both loops behind for the rest of
// the test binary, one pair per test.
func TestClose_StopsTheServersGoroutines(t *testing.T) {
	// The servers of earlier tests have been closed but may still be on
	// their way out. The loops carry nothing that says whose they are, so
	// this server's can only be told apart once none of theirs are left.
	settle := time.Now().Add(5 * time.Second)
	for countGopcuaLoops() > 0 && time.Now().Before(settle) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := countGopcuaLoops(); n > 0 {
		t.Fatalf("%d of gopcua's server loops are still running 5s after the earlier tests closed their servers: "+
			"a server has left its loops behind, and this test cannot tell its own from those", n)
	}

	// A client is connected, so the service loop has served requests and
	// the shutdown has a live channel to tear down.
	srv, client, v := startServer(t, "Flag", true)
	if got := readValue(t, client, nodeID(t, v)); got != true {
		t.Fatalf("read back %v, want true", got)
	}
	if running := countGopcuaLoops(); running < len(gopcuaLoops) {
		t.Fatalf("%d of gopcua's server loops are running after Start, want %d: this test cannot see them, so it proves nothing",
			running, len(gopcuaLoops))
	}

	_ = srv.Close()

	deadline := time.Now().Add(5 * time.Second)
	for countGopcuaLoops() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if left := countGopcuaLoops(); left > 0 {
		t.Errorf("%d of gopcua's server loops are still running 5s after Close: the server's context was never cancelled", left)
	}
}

// TestClose_ReturnsWhileARequestIsQueued pins that Close does not wait on a
// request queued behind one a fault is holding. gopcua hands every request to
// its service loop over a channel with no way out, so a Close that stopped the
// loop first would leave the queued request's sender blocked, and gopcua's own
// Close would wait for it until its 10s timeout.
func TestClose_ReturnsWhileARequestIsQueued(t *testing.T) {
	srv, held, v := startServer(t, "Flag", true)
	queued := connectClient(t, srv)
	srv.NeverAnswer(v)
	id := nodeID(t, v)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() { _, _ = readWithContext(ctx, held, id) }()
	deadline := time.Now().Add(10 * time.Second)
	for v.Reads() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if v.Reads() == 0 {
		t.Fatal("the first read never reached the node, so nothing was held")
	}
	go func() { _, _ = readWithContext(ctx, queued, id) }()
	// The second read is queued once gopcua's goroutine for its connection
	// is waiting to hand it to the service loop, which the held read keeps
	// busy.
	for !goroutineIn("opcua/server.(*channelBroker).RegisterConn", "[chan send") {
		if time.Now().After(deadline) {
			t.Fatal("the second read never queued behind the held one, so Close had nothing to wait on")
		}
		time.Sleep(time.Millisecond)
	}

	start := time.Now()
	_ = srv.Close()
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("Close took %v with a request queued: it waited on a sender the service loop no longer reads", took)
	}
}
