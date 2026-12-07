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
	"strings"
	"time"
)

// walk is the state an unset messagingMode keeps while it moves between the
// two transports. The docs call a descent "switching to unconnected
// messaging", a landing the first polls after that switch, and a climb
// "trying a CIP connection again". A set messagingMode pins one transport
// and never walks.
//
// The descent counts refusals of the retry loop (pacing.go); the climb
// counts polls on the unconnected transport. The fall from the Large to the
// standard connection size stays inside one connect of the CIP connection,
// so it is not a step of the walk. The run of refusals survives a landing
// and a climb, and only a granted Forward Open ends it: the first descent
// waits for a second refusal, while a refused climb descends again at once.
type walk struct {
	// onUnconnected is the transport the walk is on. It survives
	// reconnects, as a pinned mode does.
	onUnconnected bool

	// deliveredPolls is how many polls in a row delivered at least one
	// value. A tag the controller fails, such as a misspelled name, does not
	// break the run; a poll that lost the session or delivered nothing does.
	deliveredPolls int

	// emptyPolls is how many polls in a row delivered nothing. A landing is
	// accepted on the connect's identity reads, not on the configured tags,
	// so without this count a controller that fails every tag read would
	// keep the input on the unconnected transport for good.
	emptyPolls int

	// climbPolls is how many polls make the next climb due; zero means
	// climbAfterPolls. See nextClimbPolls.
	climbPolls int

	// pendingLanding is set by a descent and cleared by the first landing
	// message: the descent itself proves nothing.
	pendingLanding bool

	// landingWarned and emptyWarned record that the landing message and the
	// empty-landing message were warnings in this run of refusals; later
	// ones are logged at debug level.
	landingWarned bool
	emptyWarned   bool

	// descentRecorded records that this run of refusals already said the
	// switch at info level; a refused climb says it again at debug, as the
	// landing messages do.
	descentRecorded bool

	// descentRefusal is the refusal that drove the latest descent, which the
	// landing messages name. It is nil until the first descent and again
	// after a granted Forward Open.
	descentRefusal error

	// climbAfterDelivery is set by a climb after polls that delivered, and
	// cleared when the climb is granted or the walk descends. While it is
	// set, a route-path or connection-size refusal descends too: the reads
	// that delivered used the same route.
	climbAfterDelivery bool
}

// climbAfterPolls is the first climb's interval: how many polls on the
// unconnected transport that all deliver, or all deliver nothing, make the
// input try a CIP connection again.
const climbAfterPolls = 3

// nextClimbPolls is the interval after a refused climb: twice the current
// one, at least climbAfterPolls and at most ceiling / pollRate polls, so the
// walk sends Forward Opens no more often than the fully backed-off retry
// loop. A pollRate below a millisecond counts as one.
func nextClimbPolls(current int, pollRate time.Duration, ceiling time.Duration) int {
	limit := max(climbAfterPolls, int(ceiling/max(pollRate, time.Millisecond)))

	return min(2*max(current, climbAfterPolls), limit)
}

// unconnectedTransport reports whether the input reads over the unconnected
// transport, pinned there by messagingMode or walked onto it.
func (g *EIPInput) unconnectedTransport() bool {
	return g.MessagingMode == messagingModeUnconnected || g.walk.onUnconnected
}

// climbInterval is how many polls make the next climb due.
func (g *EIPInput) climbInterval() int {
	return max(g.walk.climbPolls, climbAfterPolls)
}

// climbDue reports whether the walk is on the unconnected transport and its
// last climbInterval polls all delivered or all delivered nothing.
// ReadBatch gives up the session when it is due, and Connect climbs.
func (g *EIPInput) climbDue() bool {
	interval := g.climbInterval()

	return g.walk.onUnconnected &&
		(g.walk.deliveredPolls >= interval || g.walk.emptyPolls >= interval)
}

// climbBack tries a CIP connection again. It drops the client, so the new
// one asks for the Large connection size again.
func (g *EIPInput) climbBack() {
	g.walk.climbAfterDelivery = g.walk.deliveredPolls >= g.climbInterval()
	g.walk.onUnconnected = false
	g.walk.deliveredPolls = 0
	g.walk.emptyPolls = 0
	g.CIP = nil
}

// walkGranted ends the walk's run of refusals when a Forward Open is
// granted: the next run starts at the first climb interval and warns again.
func (g *EIPInput) walkGranted() {
	g.walk.climbAfterDelivery = false
	g.walk.climbPolls = 0
	g.walk.landingWarned = false
	g.walk.emptyWarned = false
	g.walk.descentRecorded = false
	g.walk.descentRefusal = nil
}

// walkRefused handles a refused Forward Open with messagingMode unset,
// after Connect has counted and paced it. A route-path refusal reaches it
// only from a climb after polls that delivered (climbAfterDelivery).
func (g *EIPInput) walkRefused(err error) error {
	// gologix falls to the standard size inside the connect on 0x0109, so a
	// size refusal that surfaces is the standard Forward Open's, the
	// smallest size the input asks for. The input does not descend for it;
	// the retry loop keeps asking.
	if sizeRefusal(err) && !g.walk.climbAfterDelivery {
		maximum := ""
		if status, ok := refusalStatusOf(err); ok && len(status.Additional) > 1 {
			maximum = fmt.Sprintf(" — the refusal reports it as %d bytes", status.Additional[1])
		}

		return fmt.Errorf(
			"the controller refused to open a CIP connection: %w. "+
				"The connection size is the problem: the controller refused the standard Forward Open's 511 bytes, "+
				"the smallest connection size the input asks for, so its maximum connection size is below that%s",
			err, maximum)
	}

	// the first refusal of a run never descends, so a resource spike does
	// not switch the transport; a refused climb is never the first
	if g.refusals < 2 {
		return refusedForwardOpenError(err)
	}

	// an item that does not fit, or that cannot be sized, would leave a
	// running bridge quietly missing tags, so it keeps the input on the CIP
	// connection
	if gateErr := g.descentGateError(err); gateErr != nil {
		return gateErr
	}

	// The next connect attempts the new transport, on a new TCP connection
	// and session. The first landing is accepted on the connect's identity
	// reads, a later one on its first poll. The wait this refusal set paces
	// Forward Opens, and the next attempt sends none, so it is dropped.
	if g.walk.descentRefusal != nil {
		g.walk.climbPolls = nextClimbPolls(g.walk.climbPolls, g.PollRate, g.climbCeilingOrDefault())
	}
	g.walk.onUnconnected = true
	g.walk.climbAfterDelivery = false
	g.walk.deliveredPolls = 0
	g.walk.emptyPolls = 0
	g.walk.pendingLanding = true
	g.walk.descentRefusal = err
	g.refusalPause = 0
	g.CIP = nil

	g.descentRecord(err)

	return refusedForwardOpenError(err)
}

// descentRecord says that the walk switched to the unconnected transport.
// The landing messages are owed to a poll, and a controller that keeps
// refusing the unconnected transport's session registration never lets one
// run, so the switch is said here, where it happens. Info, not a warning:
// the landing warning stays the one warning per switch, and a refused climb
// says this again at debug.
func (g *EIPInput) descentRecord(err error) {
	const record = "The controller refused to open a CIP connection (%v), so the input switched to unconnected messaging; its next connect reads without a CIP connection"
	if g.walk.descentRecorded {
		g.Log.Debugf(record, err)

		return
	}
	g.walk.descentRecorded = true
	g.Log.Infof(record, err)
}

// climbCeilingOrDefault is the longest wait the climb interval may grow
// to: refusalPauseMax, unless a test set climbCeiling.
func (g *EIPInput) climbCeilingOrDefault() time.Duration {
	if g.climbCeiling > 0 {
		return g.climbCeiling
	}

	return refusalPauseMax
}

// descentGateError returns the error that keeps the input on the CIP
// connection when a configured item may not fit an unconnected reply, or
// nil. A tag known to be too big is told to leave the list, because
// messagingMode: unconnected refuses it at startup; a tag that cannot be
// sized is told to pin that mode, which reads it and fails it by name.
func (g *EIPInput) descentGateError(refused error) error {
	overCeiling, unsized := unconnectedGate(g.Items)
	if len(overCeiling) == 0 && len(unsized) == 0 {
		return nil
	}

	// With both kinds of tag, the unsized tags' remedy comes second: pinned
	// unconnected refuses an over-ceiling tag at startup.
	var wayOut strings.Builder
	if len(overCeiling) > 0 {
		fmt.Fprintf(&wayOut,
			" An unconnected read returns at most %d bytes of data per tag (%d bytes including its headers), too few for %s: take %s out of the list",
			unconnectedDataBudget, unconnectedMessageLimit, strings.Join(overCeiling, ", "), pronoun(len(overCeiling)))
		if len(unsized) == 0 {
			wayOut.WriteString(" to let the input switch")
		}
		wayOut.WriteString(".")
	}
	if len(unsized) > 0 {
		then := ""
		if len(overCeiling) > 0 {
			then = "once those are out of the list, "
		}
		doNotFit := "they do not fit"
		if len(unsized) == 1 {
			doNotFit = "it does not fit"
		}
		fmt.Fprintf(&wayOut,
			" The input cannot check the size of %s, which only the controller knows: "+
				"%sset messagingMode: unconnected to read the other tags without a connection and log %s by name if %s.",
			strings.Join(unsized, ", "), then, pronoun(len(unsized)), doNotFit)
	}

	return fmt.Errorf("the controller refused to open a CIP connection: %w. "+
		"The input stays on the CIP connection and keeps retrying instead of switching to unconnected messaging.%s",
		refused, wayOut.String())
}

// landingTagsShown is how many tag names the landing message lists before
// it counts the rest.
const landingTagsShown = 10

// landingMessage says that the input switched to unconnected messaging:
// the controller's status, the new limit, the affected tags and who has to
// act. It is said on the first poll that delivers after the switch.
func (g *EIPInput) landingMessage() {
	shown := g.Items[:min(len(g.Items), landingTagsShown)]
	names := make([]string, 0, len(shown))
	for _, item := range shown {
		names = append(names, item.name())
	}
	tags := strings.Join(names, ", ")
	if more := len(g.Items) - len(shown); more > 0 {
		tags += fmt.Sprintf(" and %d more", more)
	}

	// "about a minute" is refusalPauseMax, the ceiling of nextClimbPolls
	g.landingLog(&g.walk.landingWarned,
		"The controller refused to open a CIP connection (%v), so the input is reading over unconnected messaging, which carries at most %d bytes of data per tag (%d bytes including its headers). The tags now read without a connection: %s. "+
			"The input tries a CIP connection again after %d polls that deliver data, and waits twice as many polls after each try the controller refuses, up to about a minute. "+
			"Whoever administers the controller has to make it accept connections again for the input to return to a CIP connection; set messagingMode: unconnected to stay on unconnected messaging.",
		g.walk.descentRefusal, unconnectedDataBudget, unconnectedMessageLimit, tags, g.climbInterval())
}

// emptyLandingMessage says that the input switched to unconnected messaging
// but has read nothing for a whole climb interval, where landingMessage
// never fires.
func (g *EIPInput) emptyLandingMessage() {
	g.landingLog(&g.walk.emptyWarned,
		"The controller refused to open a CIP connection (%v), so the input switched to unconnected messaging, but its last %d polls delivered nothing: no configured tag is being read. "+
			"The input tries a CIP connection again now, and again whenever unconnected messaging delivers nothing, waiting twice as many polls after each try the controller refuses, up to about a minute. "+
			"Whoever administers the controller has to make it accept connections again, or answer unconnected reads, for the input to read data.",
		g.walk.descentRefusal, g.climbInterval())
}

// landingLog logs a landing message as a warning the first time in a run of
// refusals, recorded in *warned, and at debug level after that.
func (g *EIPInput) landingLog(warned *bool, format string, args ...any) {
	g.walk.pendingLanding = false
	if *warned {
		g.Log.Debugf(format, args...)

		return
	}
	*warned = true
	g.Log.Warnf(format, args...)
}

// deliveredPoll records a poll that delivered at least one value, and says
// the landing message if it is still owed.
func (g *EIPInput) deliveredPoll() {
	g.walk.deliveredPolls++
	g.walk.emptyPolls = 0
	if g.walk.pendingLanding {
		g.landingMessage()
	}
}

// emptyPoll records a poll that delivered nothing, and says the
// empty-landing message if it is still owed after a whole climb interval.
func (g *EIPInput) emptyPoll() {
	g.walk.deliveredPolls = 0
	g.walk.emptyPolls++
	if g.walk.pendingLanding && g.walk.emptyPolls >= g.climbInterval() {
		g.emptyLandingMessage()
	}
}

// sizeRefusal reports whether err carries extended status 0x0109, invalid
// connection size, from the target or from a router on the path (CIP
// Volume 1, Table 3-5.29). General status 0x08 is not read here although
// gologix falls to the standard size on it too: a device without Forward
// Open answers 0x08 to both sizes and may still serve unconnected reads, so
// the walk descends on it, and emptyLandingMessage speaks if those reads
// deliver nothing. The general status has to be 0x01, because the
// extended codes are defined only under it (pacing.go): under another
// general status the additional words mean something else.
func sizeRefusal(err error) bool {
	status, ok := refusalStatusOf(err)
	if !ok || status.General != 0x01 || len(status.Additional) == 0 {
		return false
	}

	return status.Additional[0] == 0x0109
}
