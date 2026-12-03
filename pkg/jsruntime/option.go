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

package jsruntime

// An Option grants one capability. Each carries whatever that capability
// needs, so granting it and wiring it are the same line. The interface is
// unimplementable outside this package: its one method is unexported.
type Option interface {
	apply(*Runner)
}

// option is the only implementation: a function run against the Runner at
// construction time.
type option func(*Runner)

func (o option) apply(r *Runner) { o(r) }

// Granted reports the capabilities this runner has, in the order they were
// granted. It is what the documentation test reads and what a plugin prints
// when a script reaches for a global this surface does not have.
func (r *Runner) Granted() []string {
	out := make([]string, len(r.granted))
	copy(out, r.granted)
	return out
}
