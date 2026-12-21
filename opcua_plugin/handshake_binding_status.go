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

// Status handling: how the binding classes a status the server returns, and
// the error types that carry the class to the engine.

package opcua_plugin

import (
	"errors"
	"fmt"
	"strings"

	"github.com/gopcua/opcua/ua"
)

// statusInfoBits are the low 16 bits of a StatusCode: the info type and the
// flags it carries (Part 4, 7.39), which qualify a condition without
// changing it. Every code the specification defines has them clear.
const statusInfoBits = ua.StatusCode(0xFFFF)

// baseStatus is code without its info bits, the condition alone.
func baseStatus(code ua.StatusCode) ua.StatusCode { return code &^ statusInfoBits }

// errNoResult is a response without the one result the request asked for.
// It is transient: nothing says the server would answer the same way again.
var errNoResult = errors.New("the server returned no result")

const (
	// statusSeverityMask reads the two bits that say how a status went: 00
	// Good, 01 Uncertain, 10 Bad.
	statusSeverityMask = ua.StatusCode(0xC0000000)
	// statusSeverityGood is the severity bits of a Good status.
	statusSeverityGood = ua.StatusCode(0)
	// statusSeverityUncertain is the severity bits of an Uncertain status.
	statusSeverityUncertain = ua.StatusCode(0x40000000)
)

// isGoodStatus reports whether the server answered Good, including a Good
// with a sub-code such as GoodLocalOverride. Uncertain is not Good: its value
// may be wrong, so it fails like Bad.
func isGoodStatus(code ua.StatusCode) bool {
	return code&statusSeverityMask == statusSeverityGood
}

// recurringStatuses are the ones the server will give again for the same
// request, so repeating cannot fix them. The rule applied: would the server
// answer the same way if this request were sent again unchanged? Transport
// faults, timeouts, session losses and overload are absent on purpose; those
// are the ones a retry can fix. Every entry carries its reason in
// TestStatusErr_MarksRecurringStatusesPersistent, which refuses a map entry
// without a row there.
var recurringStatuses = map[ua.StatusCode]bool{
	ua.StatusBadTypeMismatch:       true,
	ua.StatusBadNodeIDUnknown:      true,
	ua.StatusBadNodeIDInvalid:      true,
	ua.StatusBadAttributeIDInvalid: true,
	ua.StatusBadIndexRangeInvalid:  true,
	ua.StatusBadIndexRangeNoData:   true,
	ua.StatusBadNotWritable:        true,
	ua.StatusBadNotReadable:        true,
	ua.StatusBadOutOfRange:         true,
	ua.StatusBadNotSupported:       true,
	ua.StatusBadNotFound:           true,
	ua.StatusBadObjectDeleted:      true,
	ua.StatusBadWriteNotSupported:  true,
	ua.StatusBadUserAccessDenied:   true,
	ua.StatusBadServiceUnsupported: true,
	ua.StatusBadMethodInvalid:      true,
	ua.StatusBadArgumentsMissing:   true,
	ua.StatusBadInvalidArgument:    true,
	ua.StatusBadTooManyArguments:   true,
}

// requestErr classifies an error the request as a whole failed with, by its
// status without the info bits. A
// server that refuses the whole request, for example with
// BadServiceUnsupported, returns its status as the error, and that status is
// classed like a per-node one; anything else is a transport fault and stays
// transient.
func requestErr(err error) error {
	var code ua.StatusCode
	if errors.As(err, &code) && recurringStatuses[baseStatus(code)] {
		// The marker wraps err itself, so whatever err said around the
		// status stays reachable.
		return persistentError{err}
	}
	return err
}

// clearingStatuses are the Uncertain statuses that go away on their own once
// the plant does: the thing feeding the node comes back, and the next read is
// Good. Every other Uncertain status describes a condition that holds until a
// person changes something at the server, so an unlisted one is treated as
// holding. None of the Uncertain codes is defined by the specification as
// clearing, so the conservative default is the one that fails fast and tells
// the user which status to name.
var clearingStatuses = map[ua.StatusCode]bool{
	ua.StatusUncertainNoCommunicationLastUsableValue: true,
	ua.StatusUncertainLastUsableValue:                true,
	ua.StatusUncertain:                               true,
}

// waitingStatuses are the Bad statuses that mean the first value has not
// arrived from the device yet. The specification puts that state in Bad, not
// in Uncertain: Part 8 maps the fieldbus waiting state to Bad_NoCommunication,
// and open62541 answers BadWaitingForInitialData for a value not yet
// received. They are what a wait exists to poll through.
var waitingStatuses = map[ua.StatusCode]bool{
	ua.StatusBadWaitingForInitialData: true,
	ua.StatusBadNoCommunication:       true,
}

// readStatusErr turns a status the server answered a read with into the
// error the script and the log see. It names the status and the one remedy
// that applies to it, because the product has already decided which that is
// and a user who has to look it up has been handed that work back.
func readStatusErr(a address, code ua.StatusCode) error {
	return withStatus(code, readStatusMessage(a, code))
}

// waitHoldsErr is readStatusErr for a wait that read a status that holds.
// The remedy readStatusErr names, acceptStatusCodes, is one a wait refuses,
// so this one sends the script to opcua.read instead.
func waitHoldsErr(a address, code ua.StatusCode) error {
	name := statusName(code)
	return withStatus(code, noReadingErr("%w",
		persistentErr(
			"the server returned status %s. Only a Good status returns a value.\n"+
				"This status holds until the condition at the server changes, so waiting will not clear it.\n"+
				"A wait confirms only from a Good reading. To read the value under this status, read the node and name the status:\n\n"+
				"    opcua.read({ nodeId: %q, acceptStatusCodes: [%q] })",
			name, a.nodeID, name)))
}

// readStatusMessage is the sentence readStatusErr wraps, split out so the
// status code is attached in one place.
func readStatusMessage(a address, code ua.StatusCode) error {
	name := statusName(code)
	switch {
	case isUncertainStatus(code) && clearingStatuses[code]:
		return noReadingErr(
			"the server returned status %s. Only a Good status returns a value.\n"+
				"This status normally clears by itself. Wait for the node instead of reading it:\n"+
				"wait_until re-reads until the status is Good and your check passes, or the timeout runs out.\n\n"+
				"    opcua.wait_until({ nodeId: %q }, v => v === true, 5000)",
			name, a.nodeID)
	case isUncertainStatus(code):
		return noReadingErr("%w",
			persistentErr(
				"the server returned status %s. Only a Good status returns a value.\n"+
					"This status holds until the condition at the server changes, so waiting will not clear it.\n"+
					"To read the value under this status, name the status on the address:\n\n"+
					"    { nodeId: %q, acceptStatusCodes: [%q] }",
				name, a.nodeID, name))
	case waitingStatuses[code]:
		return noReadingErr(
			"the server returned status %s. A Bad status carries no value.\n"+
				"The device has not sent its first value yet, and this clears when it does. Wait for the node instead of reading it:\n"+
				"wait_until re-reads until the status is Good and your check passes, or the timeout runs out.\n\n"+
				"    opcua.wait_until({ nodeId: %q }, v => v === true, 5000)",
			name, a.nodeID)
	case recurringStatuses[code]:
		return persistentErr("the server returned status %s. A Bad status carries no value.", name)
	default:
		return fmt.Errorf("the server returned status %s. A Bad status carries no value", name)
	}
}

// A statusError keeps the status reachable through errors.Is while the
// message stays the one we wrote. gopcua's own text for a code is a
// sentence of its own, and appending it would say the same thing twice.
type statusError struct {
	code ua.StatusCode
	err  error
}

// withStatus attaches the status a message is about.
func withStatus(code ua.StatusCode, err error) error {
	return statusError{code: code, err: err}
}

// isUncertainStatus reports whether the severity bits say Uncertain: the
// server answered, and what it answered may be wrong.
func isUncertainStatus(code ua.StatusCode) bool {
	return code&statusSeverityMask == statusSeverityUncertain
}

// statusName is the status as the OPC UA specification writes it, which is
// also what a script puts in acceptStatusCodes and what a vendor's client
// shows. gopcua's name carries a Status prefix no specification page has,
// and spells the three initialisms in Go's style.
func statusName(code ua.StatusCode) string {
	if d, ok := ua.StatusCodes[code]; ok && d.Name != "" {
		return specSpelling.Replace(strings.TrimPrefix(d.Name, "Status"))
	}
	return fmt.Sprintf("0x%08X", uint32(code))
}

// specSpelling turns gopcua's initialisms into the specification's, as in
// BadNodeIDUnknown to BadNodeIdUnknown. Both spellings are accepted when
// reading a name back, so a name copied from either source works.
var specSpelling = strings.NewReplacer("ID", "Id", "TCP", "Tcp", "URI", "Uri", "URL", "Url")

// statusByName is statusName backwards, for reading acceptStatusCodes.
func statusByName(name string) (ua.StatusCode, bool) {
	code, ok := statusCodeByName[name]
	return code, ok
}

// statusCodeByName indexes gopcua's table, which is keyed by code, under
// both the specification's spelling and gopcua's own.
var statusCodeByName = func() map[string]ua.StatusCode {
	byName := make(map[string]ua.StatusCode, 2*len(ua.StatusCodes))
	for code, desc := range ua.StatusCodes {
		name := strings.TrimPrefix(desc.Name, "Status")
		if name == "" {
			continue
		}
		byName[name] = code
		byName[specSpelling.Replace(name)] = code
	}
	return byName
}()

// statusErr returns a status the server sent as an error, marking the ones
// it will give again persistent. The info bits qualify a status without
// changing it, so the lookup ignores them, as the read path does.
func statusErr(code ua.StatusCode) error {
	if recurringStatuses[baseStatus(code)] {
		return persistentError{code}
	}
	return code
}

// A persistentError marks a fault that repeating cannot fix: errors.Is
// matches it to handshake.ErrPersistent. It adds nothing to the text, so the
// marker does not land in the middle of a message.
type persistentError struct{ err error }

// persistentErr builds a fault that repeating cannot fix.
func persistentErr(format string, args ...any) error {
	return persistentError{fmt.Errorf(format, args...)}
}

// A noReadingError marks a read the machine answered without a reading in
// it: errors.Is matches it to handshake.ErrNoReading, and to
// handshake.ErrPersistent as well when the error it wraps is one. Like
// persistentError it adds no text, so the marker never lands in the middle
// of a message.
type noReadingError struct{ err error }

// noReadingErr builds a read the machine answered with no reading in it.
func noReadingErr(format string, args ...any) error {
	return noReadingError{fmt.Errorf(format, args...)}
}

// maxShownValue bounds how much of a value an error quotes. The error is
// logged and can be shipped off the host, so a large or sensitive value is
// cut short rather than copied into the log whole.
const maxShownValue = 128

// clipped renders a value for an error message, cut to maxShownValue bytes.
func clipped(value any) string {
	s := fmt.Sprint(value)
	if len(s) <= maxShownValue {
		return s
	}
	return fmt.Sprintf("%s…(%d bytes)", s[:maxShownValue], len(s))
}
