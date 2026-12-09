// Copyright 2024 UMH Systems GmbH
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

package s7comm_plugin

import (
	"fmt"
)

// Batching: splitting the items into requests that fit the protocol limits.

// S7 protocol limits for AGReadMulti
// Values are coming from telegram.go / multi.go from gos7 library
// also they're reproducible via wireshark
const (
	// protocol limit for AGReadMulti of 20 addresses
	maxItemsPerBatch = 20
	// request has a fixed header size and each item address is 12 bytes
	reqHeaderSize = 19
	reqItemSize   = 12
	// response has a fixed header size and each item a 4-byte header
	respHeaderSize     = 21
	respItemHeaderSize = 4
)

// buildReadBatches splits S7 addresses into batches that respect protocol limits.
func buildReadBatches(items []readItem, pduLength int) ([][]readItem, error) {
	var batches [][]readItem
	var batch []readItem

	reqBytes := reqHeaderSize
	respBytes := respHeaderSize

	for _, item := range items {
		dataSize := len(item.item.Data)
		if dataSize%2 != 0 {
			dataSize++
		}
		itemReqBytes := reqItemSize
		itemRespBytes := respItemHeaderSize + dataSize

		// Check if single item exceeds PDU size
		singleItemReqSize := reqHeaderSize + itemReqBytes
		singleItemRespSize := respHeaderSize + itemRespBytes
		if singleItemReqSize > pduLength || singleItemRespSize > pduLength {
			return nil, fmt.Errorf("address %q exceeds PDU size %d (request: %d bytes, response: %d bytes)",
				item.address, pduLength, singleItemReqSize, singleItemRespSize)
		}

		// Check all three constraints
		batchFilled := len(batch) >= maxItemsPerBatch
		reqFilled := reqBytes+itemReqBytes > pduLength
		respFilled := respBytes+itemRespBytes > pduLength

		// Start new batch if any limit is reached
		if len(batch) > 0 && (batchFilled || reqFilled || respFilled) {
			batches = append(batches, batch)
			batch = nil
			reqBytes = reqHeaderSize
			respBytes = respHeaderSize
		}

		batch = append(batch, item)
		reqBytes += itemReqBytes
		respBytes += itemRespBytes
	}

	// Append remaining items
	if len(batch) > 0 {
		batches = append(batches, batch)
	}

	return batches, nil
}
