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

package unconnected

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/danomagnum/gologix"
)

// statusError is the error for a reply that carries a CIP general status: a
// refused request, a routing error, or a partial transfer. The target
// answered, so the client keeps the session.
type statusError struct {
	general byte
	// additional holds the reply's additional status words in wire order.
	additional []uint16
	// data is whatever the reply carried after its status, a Read Tag's
	// type word left out. A partial transfer (general status 0x06) carries
	// the bytes that did fit.
	data []byte
	// routing is set for a routing error of Volume 1 Table 3-5.25, whose
	// reply carries remainingPath, the number of route path words left at
	// the router that detected the error (Table 3-5.24), instead of data.
	routing       bool
	remainingPath byte
}

// IsStatusReply reports whether err, through any number of %w wraps, is a
// reply in which the controller answered a read with a CIP status: a refused
// request, a routing error or a partial transfer. The session that carried
// such a read is up. A nil error, or an error the client raised itself, such
// as a lost socket, reports false.
func IsStatusReply(err error) bool {
	var status *statusError

	return errors.As(err, &status)
}

func (e *statusError) Error() string {
	var b strings.Builder

	switch {
	case e.routing:
		words := "words"
		if e.remainingPath == 1 {
			words = "word"
		}
		fmt.Fprintf(&b, "a router on the route path could not forward the request, with %d %s of the route path still to go; check the path setting", e.remainingPath, words)
	case e.general == 0x06:
		b.WriteString("the value does not fit into one reply, and this client does not send fragmented reads; for an array, lower its length setting until the elements fit into one reply")
	default:
		b.WriteString("the controller refused the request")
		if hint := generalStatusHint(e.general); hint != "" {
			b.WriteString("; ")
			b.WriteString(hint)
		}
	}

	fmt.Fprintf(&b, " [general status 0x%02X: %s", e.general, strings.TrimSuffix(gologix.CIPStatus(e.general).String(), "."))
	if len(e.additional) > 0 {
		words := make([]string, len(e.additional))
		for i, w := range e.additional {
			words[i] = fmt.Sprintf("0x%04X", w)
		}
		fmt.Fprintf(&b, "; additional status %s", strings.Join(words, " "))
	}
	if len(e.data) > 0 {
		fmt.Fprintf(&b, "; partial data % X", e.data)
	}
	b.WriteString("]")

	return b.String()
}

// generalStatusHint returns what to check for a refused request with
// general status general, by its meaning in Volume 1 Table B-1.1, or ""
// for a status with no advice to give. A routing error and a partial
// transfer carry their own.
func generalStatusHint(general byte) string {
	switch general {
	case 0x01: // Connection failure: "A connection related service failed along the connection path."
		return "a connection related service failed along the route path; check the path setting"
	case 0x04: // Path segment error: "The path segment identifier or the segment syntax was not understood"
		return "the controller could not parse the request path; check the tag name or the attribute"
	case 0x05: // Path destination unknown: an "object class, instance or structure element that is not known"
		return "the controller does not know the tag or the attribute; check that it exists on the controller"
	case 0x08: // Service not supported: "not implemented or was not defined for this Object Class/Instance"
		return "the device does not support this read; check that it accepts Unconnected Send messages and reads tags by name, or that the class and instance of the attribute are right"
	default:
		return ""
	}
}

// newStatusError builds the error for reply, whose general status is not
// zero. typeWord is set for a Read Tag reply, which frames whatever data it
// carries behind a type word that is not the data.
func newStatusError(reply cipReply, typeWord bool) *statusError {
	e := &statusError{general: reply.general, additional: reply.additional}

	// Table 3-5.24: the Remaining Path Size byte is "only present with
	// routing type errors", and Table 3-5.25 says which those are; without
	// the byte the status is the target's own
	if isRoutingStatus(reply.general, reply.additional) && len(reply.data) == 1 {
		e.routing = true
		e.remainingPath = reply.data[0]

		return e
	}

	e.data = reply.data
	if typeWord && len(e.data) >= 2 {
		e.data = e.data[2:]
	}

	return e
}

// isRoutingStatus reports whether general and additional are one of the
// routing errors of Volume 1 Table 3-5.25. A 0x01 status is classified by
// its first extended status word: §3-5.6.1 lets a device send more words,
// for its own debug information.
func isRoutingStatus(general byte, additional []uint16) bool {
	switch general {
	case 0x01:
		return len(additional) >= 1 && slices.Contains([]uint16{0x0204, 0x0311, 0x0312, 0x0315}, additional[0])
	case 0x02, 0x04:
		return len(additional) == 0
	default:
		return false
	}
}
