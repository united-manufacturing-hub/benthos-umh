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
	"runtime"
	"strings"
	"sync"

	"github.com/gopcua/opcua/ua"
)

// Goroutines is the stack of every goroutine, one entry each, for the tests
// in both packages.
func Goroutines() []string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Split(string(buf[:n]), "\n\n")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// HoldRead and HoldWrite are hooks that hold the service loop until the
// server closes, which is the release contract every blocking hook has to
// keep: a hook that does not select on Done cannot be let go, and the server
// never closes. They live here because both test packages pin that contract,
// and a second copy that drifted would leave one package's specs passing
// against the old one.
//
// entered receives once a request has reached the hook. released is closed
// only after Done has let the hook go, so a spec can tell a request that was
// held from one that was never held: correct code closes it at Close, and a
// hook that did not hold would close it the moment the request arrived.
//
// HoldWrite answers (BadServerHalted, false): released, not handled, so the
// value still has to be refused by the store rather than by the hook.
func HoldRead(srv *Server) (hook func(*Conn) *ua.DataValue, entered <-chan struct{}, released <-chan struct{}) {
	in, out, once := make(chan struct{}, 1), make(chan struct{}), &sync.Once{}
	return func(_ *Conn) *ua.DataValue {
		enter(in)
		<-srv.Done()
		once.Do(func() { close(out) })
		return Status(ua.StatusBadServerHalted)
	}, in, out
}

func HoldWrite(srv *Server) (hook func(*Conn, *ua.DataValue) (ua.StatusCode, bool), entered <-chan struct{}, released <-chan struct{}) {
	in, out, once := make(chan struct{}, 1), make(chan struct{}), &sync.Once{}
	return func(_ *Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
		enter(in)
		<-srv.Done()
		once.Do(func() { close(out) })
		return ua.StatusBadServerHalted, false
	}, in, out
}

// enter records that a request reached a hook, without blocking a second one.
func enter(in chan<- struct{}) {
	select {
	case in <- struct{}{}:
	default:
	}
}
