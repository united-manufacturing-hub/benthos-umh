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
	"errors"

	"github.com/danomagnum/gologix"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/unconnected"
)

// refusalStatus is the CIP status a transport's error carries: the general
// status of the reply the controller sent, every additional status word in
// wire order, the remaining path size when the reply carried one, and the
// data a partial reply attached. It is deliberately not named CIPStatus:
// gologix, which this package imports, already exports a CIPStatus, a byte.
type refusalStatus struct {
	// General is the reply's general status code.
	General byte
	// Additional holds every additional status word the reply carried, in
	// wire order. The first word is the primary extended error code; the
	// words after it are its parameters — 0x0109, a connection-size
	// refusal, may be followed by the controller's maximum connection
	// size.
	Additional []uint16
	// RemainingPath is the Remaining Path Size of an unsuccessful Forward
	// Open, Forward Close or Unconnected Send reply. The field is present
	// for routing errors only, and zero is a valid size, so Present tells
	// whether the reply carried it.
	RemainingPath gologix.RemainingPath
	// Data is the data the reply carried after its status: a partial
	// transfer — general status 0x06 — attaches the bytes that fit, which
	// are for diagnosis and never a value. Whether the reply carried data
	// is len(Data) > 0. The connected transport's driver does not hand a
	// refused reply's data out, so it is nil there.
	Data []byte
}

// refusalStatusOf returns the CIP status err carries and whether it carries
// one, for either transport and through any number of %w wraps. A nil
// error, or one without a status, reports false.
func refusalStatusOf(err error) (refusalStatus, bool) {
	// gologix gives CIPError a pointer receiver on Error, so *CIPError is
	// what implements error and the errors.As target is **CIPError.
	var cipErr *gologix.CIPError
	if errors.As(err, &cipErr) {
		return refusalStatus{
			General:       cipErr.Code,
			Additional:    cipErr.Extended,
			RemainingPath: cipErr.RemainingPath,
		}, true
	}

	if status, ok := unconnected.StatusOf(err); ok {
		return refusalStatus{
			General:       status.GeneralStatus(),
			Additional:    status.AdditionalStatus(),
			RemainingPath: status.RemainingPath(),
			Data:          status.ReplyData(),
		}, true
	}

	return refusalStatus{}, false
}

// refusalReason words the controller's reason for a refusal: the CIP
// status the refused error carried, in gologix's own rendering of one,
// which says the fact once. Rendering the error itself with %v would say
// it three times — gologix's wrap text, the CIP enum's long description
// and the status's own rendering — with a stray period before a colon
// along the way. The status is passed in rather than read off the error
// again: the one path to here, the walk's switch, is reached only through
// forwardOpenRefused, which has already read it.
func refusalReason(status refusalStatus) string {
	return (&gologix.CIPError{
		Code:          status.General,
		Extended:      status.Additional,
		RemainingPath: status.RemainingPath,
	}).Error()
}
