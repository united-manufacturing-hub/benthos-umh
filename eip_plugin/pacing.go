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

import (
	"fmt"
	"time"
)

// refusalPauseMax caps the wait before the next connect attempt, so a
// controller that has refused for hours is still asked again once a minute.
const refusalPauseMax = time.Minute

// refusalPause is the wait before the next connect attempt after the given
// number of refusals in a row: two poll intervals after the first, doubling
// per further refusal up to refusalPauseMax. A pollRate of zero or less
// disables it.
func refusalPause(pollRate time.Duration, refusals int) time.Duration {
	// every value up to zero disables the wait: a negative poll rate would
	// otherwise double into a positive one, wrapping past the cap
	if pollRate <= 0 {
		return 0
	}

	pause := pollRate
	for range refusals {
		// checked before doubling, so a long run of refusals cannot overflow
		if pause >= refusalPauseMax/2 {
			return refusalPauseMax
		}

		pause *= 2
	}

	return pause
}

// routePathRefusal reports whether err is a route-path refusal: general
// status 0x01 (Connection failure) with the extended status 0x0311 (port not
// available), 0x0312 (link address not valid) or 0x0315 (invalid segment in
// connection path), ODVA CIP Vol 1, Table 3-5.29. The extended codes are
// defined only under 0x01, and only the first additional word is the
// extended status; the words after it are parameters.
func routePathRefusal(err error) bool {
	status, ok := refusalStatusOf(err)
	if !ok || status.General != 0x01 || len(status.Additional) == 0 {
		return false
	}

	switch status.Additional[0] {
	case 0x0311, 0x0312, 0x0315:
		return true
	}

	return false
}

// refusalCount words a count of refusals: "1 time", "N times".
func refusalCount(refusals int) string {
	if refusals == 1 {
		return "1 time"
	}

	return fmt.Sprintf("%d times", refusals)
}

// routePathHint is appended to a route-path refusal instead of
// unconnectedHint: unconnected messaging sends the same route path, so only
// the path itself can fix it. It quotes the configured path, which may be
// empty for a device that needs no route path.
func routePathHint(path string) string {
	if path == "" {
		return "The controller rejects the connection path: the input's path is empty, so check whether the controller needs a route path (port and chassis slot)"
	}

	return fmt.Sprintf("The controller rejects the connection path: check the input's path %q (port and chassis slot) against the controller's configuration", path)
}

// routePathPause is the wait after a route-path refusal: refusalPauseMax
// at once, because retrying sooner cannot change the answer. A pollRate of
// zero or less disables it, as it does refusalPause.
func routePathPause(pollRate time.Duration) time.Duration {
	if pollRate <= 0 {
		return 0
	}

	return refusalPauseMax
}

// routePathRefusalError wraps a route-path refusal with the number of
// refusals in a row, the wait before the next attempt and routePathHint.
// pause comes from routePathPause, so it is either refusalPauseMax or zero,
// and zero leaves the timing out.
func routePathRefusalError(err error, refusals int, pause time.Duration, path string) error {
	count := "It has refused " + refusalCount(refusals) + " in a row"
	if pause > 0 {
		count += "; the next attempt is in one minute"
	}

	return fmt.Errorf("the controller refused to open a CIP connection: %w. %s. %s", err, count, routePathHint(path))
}
