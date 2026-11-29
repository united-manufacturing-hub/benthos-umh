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
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gopcua/opcua/server"
	"github.com/gopcua/opcua/ua"
)

// TestClose_ServesNothingMoreOfABatchItReleases pins that a batch a fault was
// holding when Close began stops there. The rest of the batch would meet its
// faults on a server whose proxy is gone, and a DropSession among them would
// find no connection to cut and report a failure no client could cause.
func TestClose_ServesNothingMoreOfABatchItReleases(t *testing.T) {
	rec := &recordingTB{T: t}
	srv := New(rec)
	slow := srv.AddVariable("Slow", int32(1))
	doomed := srv.AddVariable("Doomed", int32(2))
	srv.NeverAnswer(slow)
	f := srv.DropSession(doomed)

	answered := make(chan *ua.ReadResponse, 1)
	go func() {
		resp, _ := srv.serveRead(nil, &ua.ReadRequest{
			RequestHeader: &ua.RequestHeader{},
			NodesToRead: []*ua.ReadValueID{
				{NodeID: slow.id, AttributeID: ua.AttributeIDValue},
				{NodeID: doomed.id, AttributeID: ua.AttributeIDValue},
			},
		}, 0)
		answered <- resp.(*ua.ReadResponse)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for slow.Reads() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if slow.Reads() == 0 {
		t.Fatal("the batch never reached its first node, so nothing was held")
	}

	_ = srv.Close()
	resp := <-answered

	if f.Fired() || doomed.Reads() != 0 {
		t.Errorf("the node after the held one was served after Close: it was read %d times and its fault fired %d times",
			doomed.Reads(), f.Count())
	}
	if got := resp.Results[1].Status; got != ua.StatusBadServerHalted {
		t.Errorf("the node after the held one was answered %v, want BadServerHalted", got)
	}
	if reported := rec.reported(); len(reported) != 0 {
		t.Errorf("the server reported %q, want nothing: closing the server is not a fault", reported)
	}
}

// TestClose_DuringStartLeavesNothingListening pins that a Close racing Start
// closes the listener Start opens. gopcua's Start publishes its listener
// without a lock, and its Close skips a listener it cannot see yet, so a Close
// that ran in between would leave the port bound for the rest of the binary.
func TestClose_DuringStartLeavesNothingListening(t *testing.T) {
	for i := range 3 {
		srv := New(t)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = srv.Start(context.Background())
		}()
		_ = srv.Close()
		wg.Wait()
		if c, err := net.DialTimeout("tcp", net.JoinHostPort(srv.host, strconv.Itoa(srv.port)), time.Second); err == nil {
			_ = c.Close()
			t.Fatalf("round %d: the server still listens on %d after Close", i, srv.port)
		}
	}
}

// TestStart_RefusesAClosedServer pins that a server stays closed: a Start
// after Close would open a listener nothing closes.
func TestStart_RefusesAClosedServer(t *testing.T) {
	srv := New(t)
	_ = srv.Close()
	if err := srv.Start(context.Background()); err == nil {
		t.Fatal("Start after Close started the server")
	}
}

// TestStart_ClosesTheServerWhenItsContextEnds pins that ending Start's
// context closes the server the way Close does, so the listener goes with it
// and a later Close has nothing left to wait for.
func TestStart_ClosesTheServerWhenItsContextEnds(t *testing.T) {
	srv := New(t)
	ctx, cancel := context.WithCancel(context.Background())
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	cancel()

	addr := net.JoinHostPort(srv.host, strconv.Itoa(srv.port))
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			break
		}
		_ = c.Close()
		if time.Now().After(deadline) {
			t.Fatalf("the server still listens on %d 5s after its context ended", srv.port)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !srv.ns.isClosed() {
		t.Error("the listener is gone but the server is not closed: a fault could still hold a request")
	}
}

// TestStart_RefusesASecondStart pins that a second Start leaves the first
// one's listener alone. gopcua's Start replaces its listener with nil when the
// port is taken, which it is by the first Start, and Close then cannot close
// the listener the first Start opened.
func TestStart_RefusesASecondStart(t *testing.T) {
	srv := New(t)
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := srv.Start(context.Background()); err == nil {
		t.Error("a second Start on a running server returned no error")
	}
	_ = srv.Close()
	l, err := net.Listen("tcp", net.JoinHostPort(srv.host, strconv.Itoa(srv.port)))
	if err != nil {
		t.Fatalf("the port is still bound after Close: %v", err)
	}
	_ = l.Close()
}

// TestStart_CanBeRetriedAfterItFails pins that a Start that failed does not
// count as started, so the test can try again.
func TestStart_CanBeRetriedAfterItFails(t *testing.T) {
	srv := New(t)
	taken, err := net.Listen("tcp", net.JoinHostPort(srv.host, strconv.Itoa(srv.port)))
	if err != nil {
		t.Fatalf("take the server's port: %v", err)
	}
	if err := srv.Start(context.Background()); err == nil {
		t.Fatal("Start succeeded on a port that is taken")
	}
	_ = taken.Close()
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start after a failed Start: %v", err)
	}
}

// TestClose_StoresNothingAWriteWasHeldFor pins that a write AnswerLate was
// holding when Close began is answered BadServerHalted and not stored, so
// Value does not report a write the client was told failed.
func TestClose_StoresNothingAWriteWasHeldFor(t *testing.T) {
	srv := New(t)
	v := srv.AddVariable("Setpoint", int32(1))
	srv.AnswerLate(v, time.Hour)
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	answered := make(chan ua.StatusCode, 1)
	go func() {
		answered <- srv.ns.write(&caller{port: noConnection}, v.id, ua.AttributeIDValue,
			server.DataValueFromValue(int32(2)))
	}()
	deadline := time.Now().Add(5 * time.Second)
	for v.Writes() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if v.Writes() == 0 {
		t.Fatal("the write never reached the node, so nothing was held")
	}

	_ = srv.Close()
	if got := <-answered; got != ua.StatusBadServerHalted {
		t.Errorf("the held write was answered %v, want BadServerHalted", got)
	}
	if got := v.Value(); got != int32(1) {
		t.Errorf("Value is %v after Close released the held write, want 1: the write was stored", got)
	}
}
