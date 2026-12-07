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
)

// walk is the state an unset messagingMode keeps about the transport it
// reads over. The docs call the switch "switching to unconnected
// messaging". A set messagingMode pins one transport and never walks.
//
// The switch is counted in refusals of the retry loop (pacing.go): the
// first refusal of a run never switches, so a resource spike does not
// change the transport. Until two refusals in a row switch it, the input
// asks for a CIP connection on every connect: after the switch every
// later Connect goes straight to the unconnected transport and sends no
// Forward Open, so the switch happens at most once per process. The fall
// from the Large to the standard connection size stays inside one connect
// of the CIP connection, so it is not a step of the walk.
type walk struct {
	// onUnconnected is the transport the walk is on. It survives
	// reconnects, as a pinned mode does, and once it is set it is never
	// cleared: the input does not try a CIP connection again.
	onUnconnected bool
}

// unconnectedTransport reports whether the input reads over the unconnected
// transport, pinned there by messagingMode or switched onto it.
func (g *EIPInput) unconnectedTransport() bool {
	return g.MessagingMode == messagingModeUnconnected || g.walk.onUnconnected
}

// walkRefused handles a refused Forward Open with messagingMode unset,
// after Connect has counted and paced it. It runs only before the switch:
// after one, every later Connect goes straight to the unconnected transport
// and sends no Forward Open, so no refusal reaches it again.
func (g *EIPInput) walkRefused(err error) error {
	// gologix falls to the standard size inside the connect on 0x0109, so a
	// size refusal that surfaces is the standard Forward Open's, the
	// smallest size the input asks for. The input does not descend for it;
	// the retry loop keeps asking.
	if sizeRefusal(err) {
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
	// not switch the transport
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
	// and session. The wait this refusal set paces Forward Opens, and the
	// next attempt sends none, so it is dropped. The switch is for the life
	// of the input: every later connect reads without a CIP connection.
	g.walk.onUnconnected = true
	g.refusalPause = 0
	g.CIP = nil

	// the error carries a CIP status: Connect reaches the switch only
	// through forwardOpenRefused, which has already read it off
	status, _ := refusalStatusOf(err)
	g.fallbackWarning(status)

	// The pass itself still fails, and Benthos logs this error at error
	// level right under the switch warning, so it says what the next
	// attempt does instead of appending the hint: the hint would tell the
	// operator to set messagingMode: unconnected, the road the input has
	// just taken on its own.
	return fmt.Errorf(
		"the controller refused to open a CIP connection: %w. "+
			"The input will read the tags without a connection on the next attempt",
		err)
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

// fallbackTagsShown is how many tag names the fallback warning lists before
// it counts the rest.
const fallbackTagsShown = 10

// fallbackWarning is the one line the input writes when it falls back to
// unconnected messaging, at the moment the switch happens: the
// controller's own reason, the per-tag ceiling of the new transport, the
// configured tags, that the input will not try a CIP connection again, and
// who has to act. It is a warning, and it is said here rather than on a
// poll, because a poll is not guaranteed to ever run: a controller that
// also refuses the unconnected transport's session registration never
// lets one. The input falls back at most once per process, so the line is
// written at most once. It takes the status the refused error carried,
// which the walk has already read off it.
func (g *EIPInput) fallbackWarning(status refusalStatus) {
	shown := g.Items[:min(len(g.Items), fallbackTagsShown)]
	names := make([]string, 0, len(shown))
	for _, item := range shown {
		names = append(names, item.name())
	}
	tags := strings.Join(names, ", ")
	if more := len(g.Items) - len(shown); more > 0 {
		tags += fmt.Sprintf(" and %d more", more)
	}

	g.Log.Warnf(
		"The controller refused to open a CIP connection (%s), so the input has switched to unconnected messaging, which carries at most %d bytes of data per tag (%d bytes including its headers). The input will read the tags without a connection: %s. "+
			"The input will not try a CIP connection again until the bridge is restarted. "+
			"Whoever administers the controller has to make it accept connections again, and restart the bridge, for the input to return to a CIP connection; set messagingMode: unconnected to skip the two Forward Opens that will be refused at every start.",
		refusalReason(status), unconnectedDataBudget, unconnectedMessageLimit, tags)
}

// sizeRefusal reports whether err carries extended status 0x0109, invalid
// connection size, from the target or from a router on the path (CIP
// Volume 1, Table 3-5.29). General status 0x08 is not read here although
// gologix falls to the standard size on it too: a device without Forward
// Open answers 0x08 to both sizes and may still serve unconnected reads, so
// the walk descends on it. The general status has to be 0x01, because the
// extended codes are defined only under it (pacing.go): under another
// general status the additional words mean something else.
func sizeRefusal(err error) bool {
	status, ok := refusalStatusOf(err)
	if !ok || status.General != 0x01 || len(status.Additional) == 0 {
		return false
	}

	return status.Additional[0] == 0x0109
}
