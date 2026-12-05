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

package eip_plugin

import "time"

// SetSocketTimeout sets the socket timeout of the clients the input creates
// after the call, so a spec against a PLC that never answers does not wait
// out the 10 s default.
func (g *EIPInput) SetSocketTimeout(d time.Duration) {
	g.socketTimeout = d
}

// PauseBeforeConnect reports whether the next Connect waits a poll interval
// first, as ReadBatch arranges when it asks Benthos to reconnect.
func (g *EIPInput) PauseBeforeConnect() bool {
	return g.pauseBeforeConnect
}

// RefusalStatus exposes refusalStatus, the CIP status a transport's error
// carries.
type RefusalStatus = refusalStatus

// RefusalStatusOf exposes refusalStatusOf, which reads a RefusalStatus out
// of either transport's error.
var RefusalStatusOf = refusalStatusOf

// ForwardOpenRefused exposes forwardOpenRefused, which tells a refused
// Forward Open from the connect path's other failures.
var ForwardOpenRefused = forwardOpenRefused

// SetClimbCeiling caps how far the walk's climb interval grows, so a spec
// can drive many climbs at a pollRate of zero without thousands of polls
// per climb.
func (g *EIPInput) SetClimbCeiling(d time.Duration) {
	g.climbCeiling = d
}

// MessagingModeDescription is the messagingMode field's user-facing
// description, handed to the docs spec: the description is the field's
// documentation, and the spec pins that it names every kind of tag the size
// check cannot size.
var MessagingModeDescription = messagingModeDescription
