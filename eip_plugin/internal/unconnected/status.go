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
	"strings"

	"github.com/danomagnum/gologix"
)

// ReplyStatus is the status a CIP reply carries: its general status, every
// additional status word in wire order, the remaining path size a Forward
// Open refusal reports, and the data a reply attached after its status.
//
// It is deliberately not named CIPStatus: gologix, which this package
// imports, already exports CIPStatus, a byte, and a second type of the same
// name in the same file's scope would be two types under one name.
//
// The fields are unexported, so a status cannot be built outside this
// package: every ReplyStatus comes off a reply this transport parsed.
type ReplyStatus struct {
	// general is the reply's general status byte.
	general byte
	// additional holds the reply's additional status words in wire order.
	// A Connection Manager that would not route a request names its reason
	// here, in the words the cascade's stop list reads.
	additional []uint16
	// remainingPathSize is the remaining path size of a Forward Open
	// refusal: the count of connection path words the target did not
	// process. Read replies never carry the field, and report it as
	// absent. Nothing in this transport sets it; the connected transport's
	// refusal surfacing will, through a constructor in the rung that adds
	// it.
	remainingPathSize *byte
	// data is whatever the reply carried after its status. A partial
	// transfer — general status 0x06 — carries the bytes that did fit.
	data []byte
}

// GeneralStatus returns the reply's general status.
func (s ReplyStatus) GeneralStatus() byte {
	return s.general
}

// AdditionalStatus returns every additional status word of the reply, in
// wire order.
func (s ReplyStatus) AdditionalStatus() []uint16 {
	return s.additional
}

// RemainingPathSize returns the remaining path size the reply reported and
// whether the reply carried one. A Forward Open refusal carries the count
// of connection path words the target did not process; every reply this
// transport parses carries none and reports it as absent.
func (s ReplyStatus) RemainingPathSize() (byte, bool) {
	if s.remainingPathSize == nil {
		return 0, false
	}

	return *s.remainingPathSize, true
}

// ReplyData returns the data the reply carried after its status. Whether
// the reply carried data is len(ReplyData()) > 0: a partial transfer, a
// general status 0x06 Read Tag, carries the bytes that fit into the reply
// packet, and they ride here for diagnosis.
func (s ReplyStatus) ReplyData() []byte {
	return s.data
}

// StatusError is the error a transport returns for a reply that carries a
// CIP status: a refused read, a Connection Manager that would not route
// the request, or a partial transfer whose partial data rides in the
// status. The status is read through [StatusOf]; nothing outside this
// package needs the type.
type StatusError struct {
	status ReplyStatus
	// wrapper is set when the reply arrived as the Unconnected Send's own
	// reply service (0xD2) rather than the embedded service's: the status
	// is then the Connection Manager's, not the embedded request's.
	wrapper bool
}

// Error names the status the reply carried, with gologix's own wording for
// the general status, every additional status word in wire order and, when
// the reply carried data, the partial data, so the per-tag skip path's log
// line shows all of it.
func (e *StatusError) Error() string {
	var b strings.Builder

	if e.wrapper {
		b.WriteString("the Connection Manager refused the unconnected send: ")
	} else {
		b.WriteString("CIP reply: ")
	}
	fmt.Fprintf(&b, "general status 0x%02X (%s)", e.status.general, gologix.CIPStatus(e.status.general))

	if len(e.status.additional) > 0 {
		words := make([]string, len(e.status.additional))
		for i, w := range e.status.additional {
			words[i] = fmt.Sprintf("0x%04X", w)
		}
		fmt.Fprintf(&b, ", additional status [%s]", strings.Join(words, " "))
	}
	if len(e.status.data) > 0 {
		fmt.Fprintf(&b, ", partial data [% X]", e.status.data)
	}

	return b.String()
}

// newStatusError builds the error for a reply that carries a status. The
// connected transport will wrap its Forward Open refusals in StatusError
// too, with a remaining path size; the constructor for that is the rung
// that needs it, not this one.
func newStatusError(general byte, additional []uint16, data []byte, wrapper bool) *StatusError {
	return &StatusError{status: ReplyStatus{
		general:    general,
		additional: additional,
		data:       data,
	}, wrapper: wrapper}
}

// StatusOf returns the CIP status the error carries and whether it carries
// one. It is the one helper for reading a transport's status: the demotion
// test, the retry classification, the error text and the cascade's stop
// list all read a refusal through it, and never type-assert for themselves.
// It finds the status through any number of %w wraps, so a transport may
// add its own context around the refusal; an error without a status, or a
// nil error, reports false.
func StatusOf(err error) (ReplyStatus, bool) {
	var statusErr *StatusError
	if errors.As(err, &statusErr) {
		return statusErr.status, true
	}

	return ReplyStatus{}, false
}
