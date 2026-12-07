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

package faulteip

import (
	"runtime"
	"strings"
)

// Goroutines returns the stack of every goroutine, one entry each.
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

// OnServeExit makes every serve goroutine of s call exit as it ends.
func OnServeExit(s *Server, exit func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.serveExit = exit
}

// WithoutKernelWitness makes s's kernel witness unavailable, as it is off
// Linux.
func WithoutKernelWitness(s *Server) {
	s.noKernelWitness.Store(true)
}

// CountHeld exposes countHeld, the parser of the kernel socket table.
var CountHeld = countHeld

// FaultNames lists the name of every fault kind, in kind order.
func FaultNames() []string {
	var names []string
	for k := faultKind(1); ; k++ {
		info, ok := kinds[k]
		if !ok {
			return names
		}
		names = append(names, info.name)
	}
}
