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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// TestServerCloseIsNotAClientClose pins that teardown never reads as a client
// close, so a spec cannot pass because the fixture went away.
func TestServerCloseIsNotAClientClose(t *testing.T) {
	srv := faulteip.New(t)
	_ = dialRegistered(t, srv)
	c := waitForConn(t, srv)

	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if closedWithin(c.ClosedByClient(), openFor) {
		t.Fatal("the server's own Close was reported as a client close")
	}
	if c.Dropped() {
		t.Error("the server's own Close was reported as a drop")
	}
}

// TestCloseLeavesNoGoroutines pins that Close waits for every goroutine the
// server started. A serve goroutine is held open as it ends, so a Close that
// does not wait returns while it is held.
func TestCloseLeavesNoGoroutines(t *testing.T) {
	srv := faulteip.New(t)
	held := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	// runs before the Close that New registers, so a failed test cannot
	// leave that Close waiting on the held goroutine
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	faulteip.OnServeExit(srv, func() {
		close(held)
		<-release
	})
	_ = dialRegistered(t, srv)
	_ = waitForConn(t, srv)

	closed := make(chan error, 1)
	go func() { closed <- srv.Close() }()
	if !closedWithin(held, within) {
		t.Fatal("could not set the test up: the serve goroutine never ended")
	}
	select {
	case <-closed:
		t.Fatal("Close returned while a serve goroutine was still running")
	case <-time.After(openFor):
	}

	once.Do(func() { close(release) })
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	for _, g := range faulteip.Goroutines() {
		if strings.Contains(g, "faulteip.(*Server).serve") || strings.Contains(g, "faulteip.(*Server).accept") {
			t.Fatalf("a server goroutine outlived Close:\n%s", g)
		}
	}
}

// TestAServerErrorFailsTheTest pins that a request the server cannot answer
// is reported by Err, and that the cleanup New registers fails the test with
// it, so a spec that never checks Err still cannot pass on it.
func TestAServerErrorFailsTheTest(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	// tb's cleanups run only if the test gets that far; Close is idempotent
	t.Cleanup(func() { _ = srv.Close() })
	conn, handle := dialSession(t, srv)

	// a SendRRData too short to carry a service
	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: []byte{0, 0, 0, 0}})

	deadline := time.Now().Add(within)
	for srv.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("a request the server cannot answer was not reported by Err")
		}
		time.Sleep(time.Millisecond)
	}

	tb.runCleanups()
	if !strings.Contains(tb.errors.String(), "SendRRData request of 4 bytes has no service") {
		t.Fatalf("the cleanup did not fail the test with the server's error; Errorf got %q", tb.errors.String())
	}
}

// TestACleanServerPassesTheTest pins the other half: a server that ran into
// no error of its own does not fail the test.
func TestACleanServerPassesTheTest(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	// tb's cleanups run only if the test gets that far; Close is idempotent
	t.Cleanup(func() { _ = srv.Close() })
	conn := dialRegistered(t, srv)
	_ = conn.Close()

	tb.runCleanups()
	if tb.errors.Len() != 0 || tb.fatal.Len() != 0 {
		t.Fatalf("a clean server failed the test: Errorf %q, Fatalf %q", tb.errors.String(), tb.fatal.String())
	}
}
