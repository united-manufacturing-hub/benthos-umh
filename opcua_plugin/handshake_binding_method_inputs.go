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

// The method input lookup: the declared input types of a method, read from
// its InputArguments property, so call_method converts each input to the
// type the method takes.

package opcua_plugin

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gopcua/opcua/id"
	"github.com/gopcua/opcua/ua"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// declaredInputTypes returns the types the method at a declares for its
// inputs, in declaration order, with "" for an input the binding cannot
// convert to its declared type. It returns nil, and Call then maps every
// input by its Go type, when the client cannot browse, when the method
// declares no InputArguments, or when the declaration cannot be read for good
// (a persistent fault, such as a server without the Browse service). A
// lookup that failed for a reason a retry can fix, such as a lost
// connection, is returned as a transient error, and no call is sent: the
// Go-type mapping would send a strict server variants it refuses.
func (b *binding) declaredInputTypes(ctx context.Context, c opcuaClient, a address) ([]string, error) {
	bc, ok := c.(browser)
	if !ok {
		return nil, nil
	}
	property, err := inputArgumentsNode(ctx, bc, a.node)
	if errors.Is(err, errNoInputArguments) {
		return nil, nil
	}
	var types []string
	if err == nil {
		types, err = argumentTypes(ctx, c, property)
	}
	if err != nil {
		if !errors.Is(err, handshake.ErrPersistent) {
			return nil, fmt.Errorf("look up the method's input types: %w", err)
		}
		b.log.Debugf("call %s: inputs keep the Go-type mapping: %v", b.Describe(a), err)
		return nil, nil
	}
	return types, nil
}

// errNoInputArguments is a method that declares no InputArguments property.
var errNoInputArguments = errors.New("the method has no InputArguments property")

// maxBrowsePages bounds how many BrowseNext pages the lookup follows, so a
// server that keeps returning continuation points cannot hold a call that
// has no deadline. A method has a handful of properties; a real server fits
// them on the first page.
const maxBrowsePages = 16

// inputArgumentsNode finds the InputArguments property of a method,
// following the continuation points of a server that pages its references,
// and releasing the one it no longer needs once the property is found.
func inputArgumentsNode(ctx context.Context, bc browser, method *ua.NodeID) (*ua.NodeID, error) {
	resp, err := bc.Browse(ctx, &ua.BrowseRequest{
		NodesToBrowse: []*ua.BrowseDescription{{
			NodeID:          method,
			BrowseDirection: ua.BrowseDirectionForward,
			ReferenceTypeID: ua.NewNumericNodeID(0, id.HasProperty),
			IncludeSubtypes: true,
			ResultMask:      uint32(ua.BrowseResultMaskAll),
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("browse the method: %w", requestErr(err))
	}
	results := resp.Results
	for page := 0; ; page++ {
		if len(results) == 0 || results[0] == nil {
			// Unlike an operation's missing result, which is transient, a
			// lookup that keeps coming back empty must not block every
			// call: it is persistent, and the inputs keep the Go-type
			// mapping.
			return nil, persistentError{fmt.Errorf("browse the method: %w", errNoResult)}
		}
		result := results[0]
		if !isGoodStatus(result.StatusCode) {
			return nil, fmt.Errorf("browse the method: %w", statusErr(result.StatusCode))
		}
		for _, ref := range result.References {
			if ref != nil && isStandardInputArguments(ref.BrowseName) && ref.NodeID != nil {
				if len(result.ContinuationPoint) > 0 {
					releaseContinuationPoint(ctx, bc, result.ContinuationPoint)
				}
				return ref.NodeID.NodeID, nil
			}
		}
		if len(result.ContinuationPoint) == 0 {
			return nil, errNoInputArguments
		}
		if page+1 >= maxBrowsePages {
			releaseContinuationPoint(ctx, bc, result.ContinuationPoint)
			return nil, persistentErr("browse the method: no InputArguments in the first %d pages", maxBrowsePages)
		}
		next, err := bc.BrowseNext(ctx, &ua.BrowseNextRequest{
			ContinuationPoints: [][]byte{result.ContinuationPoint},
		})
		if err != nil {
			// A failed request leaves the point's state unknown: the server
			// may still hold it. Releasing one it already freed is harmless.
			releaseContinuationPoint(ctx, bc, result.ContinuationPoint)
			return nil, fmt.Errorf("browse the method's next page: %w", requestErr(err))
		}
		results = next.Results
	}
}

// isStandardInputArguments reports whether a browse name is the standard
// InputArguments property, 0:InputArguments. A vendor may put a property of
// the same name in its own namespace, and that one holds whatever the vendor
// chose, not the argument list.
func isStandardInputArguments(name *ua.QualifiedName) bool {
	return name != nil && name.NamespaceIndex == 0 && name.Name == "InputArguments"
}

// releaseTimeout bounds the release of a continuation point. The release
// runs on its own clock, because the lookup often gives up on the point
// exactly when its context has ended, and a release sent on that context
// would never leave the client. It is short, so a server that does not
// answer the release holds the call up by this much at most.
const releaseTimeout = 500 * time.Millisecond

// releaseContinuationPoint tells the server to free a continuation point the
// lookup will not follow. A server holds only a few per session, so an
// abandoned one could starve the next browse until it times out. Its failure
// changes nothing for the call, so it is not returned.
func releaseContinuationPoint(ctx context.Context, bc browser, point []byte) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	_, _ = bc.BrowseNext(ctx, &ua.BrowseNextRequest{
		ReleaseContinuationPoints: true,
		ContinuationPoints:        [][]byte{point},
	})
}

// argumentTypes reads an InputArguments property and returns the type name
// of each argument, or "" for an array argument or a type the binding does
// not convert. An array has no single value form, so its declared element
// type cannot guide the conversion. A property that holds no argument list
// is persistent: the server would answer the same way again.
func argumentTypes(ctx context.Context, c opcuaClient, property *ua.NodeID) ([]string, error) {
	resp, err := c.Read(ctx, &ua.ReadRequest{NodesToRead: []*ua.ReadValueID{
		{NodeID: property, AttributeID: ua.AttributeIDValue},
	}})
	if err != nil {
		return nil, fmt.Errorf("read InputArguments: %w", requestErr(err))
	}
	if len(resp.Results) == 0 || resp.Results[0] == nil {
		// Persistent, as in inputArgumentsNode.
		return nil, persistentError{fmt.Errorf("read InputArguments: %w", errNoResult)}
	}
	if !isGoodStatus(resp.Results[0].Status) {
		return nil, fmt.Errorf("read InputArguments: %w", statusErr(resp.Results[0].Status))
	}
	if resp.Results[0].Value == nil {
		return nil, persistentErr("read InputArguments: no value")
	}
	eos, ok := resp.Results[0].Value.Value().([]*ua.ExtensionObject)
	if !ok {
		return nil, persistentErr("InputArguments is %T, not an argument list", resp.Results[0].Value.Value())
	}
	types := make([]string, len(eos))
	for i, eo := range eos {
		var arg *ua.Argument
		if eo != nil {
			arg, _ = eo.Value.(*ua.Argument)
		}
		if arg == nil || arg.DataType == nil {
			return nil, persistentErr("InputArguments entry %d is not an argument", i)
		}
		if arg.ValueRank < 0 { // a scalar
			types[i] = dataTypeName(arg.DataType)
		}
	}
	return types, nil
}
