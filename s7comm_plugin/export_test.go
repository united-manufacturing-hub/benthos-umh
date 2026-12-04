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

package s7comm_plugin

import (
	"context"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// NewGos7ClientForTest wraps a stand-in for the gos7 client in the real
// adapter, so a test checks the request that would go on the wire.
func NewGos7ClientForTest(session gos7Session, pduLength int) Client {
	return &gos7Client{session: session, pduLength: pduLength}
}

// NewGos7ClientWithCloseForTest is NewGos7ClientForTest with the function Close calls.
func NewGos7ClientWithCloseForTest(session gos7Session, pduLength int, closeFn func() error) Client {
	return &gos7Client{session: session, pduLength: pduLength, close: closeFn}
}

// ConnectGos7ForTest opens a connection with the real gos7 adapter.
func ConnectGos7ForTest(ctx context.Context, tcpDevice string, rack int, slot int, timeout time.Duration) (Client, error) {
	return newGos7Client(ctx, connectionConfig{tcpDevice: tcpDevice, rack: rack, slot: slot, timeout: timeout})
}

// UseClientFactoryForTest makes Connect open its client through factory.
func (s *input) UseClientFactoryForTest(factory func(tcpDevice string, rack int, slot int, timeout time.Duration) (Client, error)) {
	s.newClient = func(_ context.Context, conn connectionConfig) (Client, error) {
		return factory(conn.tcpDevice, conn.rack, conn.slot, conn.timeout)
	}
}

// ConnectionForTest is the connection fields of a parsed config.
type ConnectionForTest struct {
	TCPDevice string
	Rack      int
	Slot      int
	Timeout   time.Duration
}

// ParseConnectionForTest returns the connection fields of a parsed config.
func ParseConnectionForTest(conf *service.ParsedConfig) (ConnectionForTest, error) {
	conn, err := parseConnectionConfig(conf)
	return ConnectionForTest{TCPDevice: conn.tcpDevice, Rack: conn.rack, Slot: conn.slot, Timeout: conn.timeout}, err
}

// AddressRegexpForTest is the expression an input address is matched against.
func AddressRegexpForTest() string { return addressRegexp }

// DataTypeTokensForTest lists every type token of an address.
func DataTypeTokensForTest() []string {
	tokens := make([]string, 0, len(typeCodes))
	for token := range typeCodes {
		tokens = append(tokens, string(token))
	}
	return tokens
}

// AreaTokensForTest lists every area token of an address.
func AreaTokensForTest() []string {
	tokens := make([]string, 0, len(areaCodes))
	for token := range areaCodes {
		tokens = append(tokens, string(token))
	}
	return tokens
}

// ConfigSpecForTest is the config spec of the input.
func ConfigSpecForTest() *service.ConfigSpec { return configSpec }

// ParsedAddressForTest is a parsed address as a test sees it.
type ParsedAddressForTest struct {
	Address string
	Item    Item
	Decode  func([]byte) any
}

func parsedForTest(items []readItem) []ParsedAddressForTest {
	parsed := make([]ParsedAddressForTest, 0, len(items))
	for _, item := range items {
		parsed = append(parsed, ParsedAddressForTest{Address: item.address, Item: item.item, Decode: item.decode})
	}

	return parsed
}

// ParseAddressesForTest parses addresses the way the input does.
func ParseAddressesForTest(addresses []string) ([]ParsedAddressForTest, error) {
	items, err := parseAddresses(addresses)
	if err != nil {
		return nil, err
	}

	return parsedForTest(items), nil
}

// BuildBatchesForTest splits parsed addresses into requests for a PDU size.
func BuildBatchesForTest(parsed []ParsedAddressForTest, pduSize int) ([][]ParsedAddressForTest, error) {
	items := make([]readItem, 0, len(parsed))
	for _, address := range parsed {
		items = append(items, readItem{address: address.Address, item: address.Item, decode: address.Decode})
	}
	batches, err := buildReadBatches(items, pduSize)
	if err != nil {
		return nil, err
	}
	result := make([][]ParsedAddressForTest, 0, len(batches))
	for _, batch := range batches {
		result = append(result, parsedForTest(batch))
	}

	return result, nil
}

// InputForTest is the s7comm input.
type InputForTest = input

// InputOptionsForTest sets up an input for a test. With a PDULength the
// batches are built up front, as Connect would after it negotiated the size.
type InputOptionsForTest struct {
	Addresses        []string
	PDULength        int
	Client           Client
	Log              *service.Logger
	TimeBetweenReads time.Duration
	TCPDevice        string
	Rack             int
	Slot             int
	Timeout          time.Duration
}

// NewInputForTest builds an input without a connection.
func NewInputForTest(options InputOptionsForTest) (*InputForTest, error) {
	addresses, err := parseAddresses(options.Addresses)
	if err != nil {
		return nil, err
	}
	in := &input{
		conn:             connectionConfig{tcpDevice: options.TCPDevice, rack: options.Rack, slot: options.Slot, timeout: options.Timeout},
		timeBetweenReads: options.TimeBetweenReads,
		client:           options.Client,
		log:              options.Log,
		addresses:        addresses,
	}
	if options.PDULength > 0 {
		in.batches, err = buildReadBatches(addresses, options.PDULength)
		if err != nil {
			return nil, err
		}
	}

	return in, nil
}

// BatchesForTest returns the batches the input has built.
func (s *input) BatchesForTest() [][]ParsedAddressForTest {
	result := make([][]ParsedAddressForTest, 0, len(s.batches))
	for _, batch := range s.batches {
		result = append(result, parsedForTest(batch))
	}

	return result
}

// TimeBetweenReadsForTest returns the wait between two reads.
func (s *input) TimeBetweenReadsForTest() time.Duration { return s.timeBetweenReads }

// SetTimeBetweenReadsForTest changes the wait between two reads.
func (s *input) SetTimeBetweenReadsForTest(wait time.Duration) { s.timeBetweenReads = wait }

// SetDisableCPUInfoForTest turns the CPU information request off or on.
func (s *input) SetDisableCPUInfoForTest(disable bool) { s.disableCPUInfo = disable }
