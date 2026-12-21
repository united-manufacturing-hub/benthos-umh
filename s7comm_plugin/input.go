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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/compatibility"
)

// The s7comm input: its config spec, the address list and the read loop.

const defaultTimeBetweenReads = time.Second

//------------------------------------------------------------------------------

// input is the s7comm input: it reads the configured addresses from a PLC.
type input struct {
	conn             connectionConfig
	timeBetweenReads time.Duration
	disableCPUInfo   bool
	client           plcClient
	log              *service.Logger
	addresses        []readItem   // All parsed addresses (before batching)
	batches          [][]readItem // Batches calculated after connect with actual PDU

	// newClient opens the connection: the gos7 adapter, or a fake in a test.
	newClient clientFactory
}

// readItem is one address to read: the string the user wrote, the item it
// parses to and the decoder of its type. kind names the type, so that the same
// bytes may be read as two types but not twice as one. location is the
// address without its options, sent as s7_address.
type readItem struct {
	address   string
	location  string
	oldFormat bool
	decode    decoderFunc
	kind      string
	item      dataItem
}

// parseAddresses parses the addresses of the config in order into the items
// to read. The error names the first address it refuses.
func parseAddresses(addresses []string) ([]readItem, error) {
	parsedAddresses := make([]readItem, 0, len(addresses))

	for _, address := range addresses {
		parsed, err := parseReadItem(address)
		if err != nil {
			return nil, fmt.Errorf("address %q: %w", address, err)
		}
		parsedAddresses = append(parsedAddresses, parsed)
	}

	// check for duplicates
	for i, a := range parsedAddresses {
		for j, b := range parsedAddresses {
			if i == j {
				continue
			}
			// The type token counts too: C.W5 and C.I5 share the counter
			// transport but decode differently, so they are two tags.
			if a.kind == b.kind && a.item.sameRead(b.item) {
				return nil, fmt.Errorf("duplicate address %q", a.address)
			}
			// DB1.DBW0 and DB1.DBW0:type=Int send the same s7_address with
			// two values, so one tag would get both. DB1.W0 and DB1.DBW0
			// have two locations, so they stay two tags.
			if i < j && a.location == b.location && a.kind != b.kind {
				return nil, fmt.Errorf("addresses %q and %q read %s as %s and as %s, and both would send s7_address %q: keep one of them", a.address, b.address, a.location, a.kind, b.kind, a.location)
			}
			// DB1.DBB0:type=String[1] and DB1.DBB0:type=String[3] read two
			// lengths and would send one s7_address with two values.
			if i < j && a.location == b.location && a.kind == b.kind && !a.item.sameRead(b.item) {
				return nil, fmt.Errorf("addresses %q and %q read %s with two lengths, and both would send s7_address %q: keep one of them", a.address, b.address, a.location, a.location)
			}
		}
	}

	return parsedAddresses, nil
}

// replacedAddress is an address in the old format that a unified address
// replaces.
type replacedAddress struct {
	old, unified string
}

// dropReplacedOldAddresses drops every address in the old format that reads
// the same bytes as a unified address, whatever their types: the unified
// address is the one to keep, so DB1.W0 next to DB1.DBW0 reads once.
// Counters and timers are kept: without correct_counter_timer_reads, T.W3
// reads timer 24, not the timer T3 reads.
func dropReplacedOldAddresses(items []readItem) ([]readItem, []replacedAddress) {
	kept := make([]readItem, 0, len(items))
	var replaced []replacedAddress
	for _, old := range items {
		unified, found := replacingAddress(old, items)
		if !found {
			kept = append(kept, old)
			continue
		}
		replaced = append(replaced, replacedAddress{old: old.address, unified: unified})
	}
	return kept, replaced
}

// replacingAddress returns the unified address that reads the same bytes as
// old, if old is in the old format and there is one.
func replacingAddress(old readItem, items []readItem) (string, bool) {
	if !old.oldFormat || old.item.AreaCode == areaCodeCounter || old.item.AreaCode == areaCodeTimer {
		return "", false
	}
	for _, other := range items {
		if !other.oldFormat && old.item.sameBytes(other.item) {
			return other.address, true
		}
	}
	return "", false
}

// overlappingAddresses describes every pair of addresses that read some of the
// same memory, such as `"DB1.DW0" and "DB1.DBB0" overlap`. Both are still read
// and each publishes its own value.
func overlappingAddresses(items []readItem) []string {
	var overlaps []string
	for i, a := range items {
		if !a.item.spanKnown() {
			continue
		}
		for _, b := range items[i+1:] {
			if !b.item.spanKnown() {
				continue
			}
			aStart, aEnd := a.item.span()
			bStart, bEnd := b.item.span()
			if a.item.AreaCode != b.item.AreaCode || a.item.DBNumber != b.item.DBNumber || aStart >= bEnd || bStart >= aEnd {
				continue
			}
			relation := "overlap"
			if aStart == bStart && aEnd == bEnd {
				relation = "read the same memory"
			}
			overlaps = append(overlaps, fmt.Sprintf("%q and %q %s", a.address, b.address, relation))
		}
	}
	return overlaps
}

// spanKnown reports whether span can place the item. A bit in a counter or
// timer area cannot be placed: gos7 sends its start unmultiplied, and what a
// PLC reads there is not known.
func (i dataItem) spanKnown() bool {
	isCounterOrTimer := i.AreaCode == areaCodeCounter || i.AreaCode == areaCodeTimer
	return !isCounterOrTimer || i.TypeCode != typeCodeBit
}

// span returns the memory an item reads as a half-open range: in bits for
// the byte areas, in elements for counters and timers. A counter or timer read
// with the Word transport starts at eight times its number, as gos7 sends it.
func (i dataItem) span() (int, int) {
	switch {
	case i.AreaCode == areaCodeCounter || i.AreaCode == areaCodeTimer:
		start := i.ByteOffset
		if i.TypeCode != typeCodeCounter && i.TypeCode != typeCodeTimer {
			start *= 8
		}
		return start, start + max(len(i.Data)/2, 1)
	case i.TypeCode == typeCodeBit:
		start := i.ByteOffset*8 + i.Bit
		return start, start + 1
	default:
		start := i.ByteOffset * 8
		return start, start + len(i.Data)*8
	}
}

// sameBytes reports whether two items cover the same bytes or bit, whatever
// transport reads them: the same area, block, start, bit and length.
func (i dataItem) sameBytes(other dataItem) bool {
	isBit, otherIsBit := i.TypeCode == typeCodeBit, other.TypeCode == typeCodeBit
	return i.AreaCode == other.AreaCode &&
		i.DBNumber == other.DBNumber &&
		i.ByteOffset == other.ByteOffset &&
		isBit == otherIsBit &&
		i.Bit == other.Bit &&
		len(i.Data) == len(other.Data)
}

// sameRead reports whether two items read the same bytes: the same area, block,
// offset, bit, type code, amount and buffer size.
func (i dataItem) sameRead(other dataItem) bool {
	return i.AreaCode == other.AreaCode &&
		i.TypeCode == other.TypeCode &&
		i.DBNumber == other.DBNumber &&
		i.ByteOffset == other.ByteOffset &&
		i.Bit == other.Bit &&
		i.Amount == other.Amount &&
		len(i.Data) == len(other.Data)
}

// parseReadItem parses one unified address or one address in the old format.
func parseReadItem(address string) (readItem, error) {
	if isUnifiedAddress(address) {
		parsed, err := parseAddress(address)
		if err != nil {
			return readItem{}, err
		}
		return readItem{address: address, location: parsed.location, decode: parsed.typ.decode, kind: parsed.typ.name, item: parsed.item}, nil
	}

	if !deprecatedRegexAddr.MatchString(address) {
		return readItem{}, errors.New("invalid address: not a unified address, such as DB5.DBW2 or MW12, nor an address in the old format, such as DB5.W2 in capitals")
	}
	item, token, err := parseDeprecatedAddress(address)
	if err != nil {
		return readItem{}, err
	}

	return readItem{address: address, location: address, oldFormat: true, decode: deprecatedDecoderFor(token), kind: string(token), item: item}, nil
}

// compatibilityFlags is the set of compatibility flags the s7comm input
// recognizes inside its `compatibility` config block.
var compatibilityFlags = compatibility.New()

// correctCounterTimerReads is the compatibility flag
// correct_counter_timer_reads: read a counter or timer address such as C.W5
// with the counter or timer transport, so it reads counter 5 rather than
// counter 40. It covers C.W, C.I, T.W and T.I only. Off by default, because
// switching it on changes the value of each such address with a number other
// than 0 (ENG-9022).
var correctCounterTimerReads = compatibilityFlags.Declare("correct_counter_timer_reads",
	"Read the counter or timer you addressed instead of a different one.")

// configSpec defines the configuration options available for the input plugin.
// It outlines the required information to establish a connection with the PLC and the data to be read.
var configSpec = service.NewConfigSpec().
	Summary("Creates an input that reads data from Siemens S7 PLCs. Created & maintained by the United Manufacturing Hub. About us: www.umh.app").
	Description("This input plugin enables Benthos to read data directly from Siemens S7 PLCs using the S7comm protocol. " +
		"Configure the plugin by specifying the PLC's IP address, rack and slot numbers, and the data blocks to read.").
	Field(service.NewStringField("tcpDevice").
		Description("IP address or hostname of the S7 PLC, optionally with port. Format: '192.168.1.100' or '192.168.1.100:102'. If no port is specified, the default S7 port 102 is used. Ensure to pick the IP address from your hardware configuration.").
		Examples("192.168.1.100", "192.168.1.100:102", "10.0.0.50:20000", "plc.local")).
	Field(service.NewIntField("rack").
		Description("Rack number from hardware configuration, usually 0.").
		Default(0).
		Examples(0, 1, 2)).
	Field(service.NewIntField("slot").
		Description("Slot number from hardware configuration, usually 1.").
		Default(1).
		Examples(1, 2, 3)).
	Field(service.NewDurationField("timeBetweenReads").
		Description("The time we are waiting between read-cycles from the s7 device. Be careful to not overflow the device with very low rates here as this might crash the plc.").
		Default(defaultTimeBetweenReads.String()).
		Advanced().
		Examples("1000ms", "1s", "200ms")).
	Field(service.NewIntField("timeout").
		Description("The timeout duration in seconds for connection attempts and read requests.").
		Default(10).
		Optional().
		Advanced().
		Examples(10, 5, 30)).
	Field(service.NewIntField("batchMaxSize").
		Description("DEPRECATED: PDU size is now automatically negotiated with the PLC. This field is ignored.").
		Optional().
		Deprecated()).
	Field(service.NewBoolField("disableCPUInfo").
		Description("Set this to true to not fetch CPU information from the PLC. Should be used when you get the error 'Failed to get CPU information'").
		Default(false).
		Optional().
		Advanced().
		Examples(false, true)).
	Field(service.NewStringListField("addresses").
		Description("Unified addresses to read: a Siemens address as TIA Portal shows it, without the leading %, then options such as :type=Real. Addresses are automatically batched to respect "+
			"protocol limits (max 20 per request) and PDU size. "+
			"Format: <area><size><offset>[.<bit>][:type=<Type>], for example DB5.DBD4:type=Real, DB5.DBX0.1, MW12:type=Int, I0.1. "+
			"Areas: DB<n>.DB (data block), M (bit memory), I (input), Q (output), T<n> (timer); counters only in the old format (C.W5). "+
			"Size letters: X (bit, add the bit number 0-7), B (byte), W (word), D (double word). Without type= the size letter gives Bool, Byte, Word or DWord. "+
			"Types: Bool, Byte, Char, Word, Int, S5Time, Date, DWord, DInt, Real, TOD, LReal, LTOD, DT, LDT, DTL, String[n], WString[n]. "+
			"A type longer than 4 bytes uses B with its start byte, for example DB5.DBB12:type=LReal. "+
			"The old format (DB1.DW20, MK.W0, PE.X0.1) is still read.").
		Examples([]string{"DB5.DBD4:type=Real"}, []string{"DB5.DBX0.1"}, []string{"MW12:type=Int", "M10.1"}, []string{"DB5.DBB20:type=String[20]", "DB3.DBB160:type=DTL"}, []string{"DB1.DW20"})).
	Field(compatibilityFlags.Field())

// newInput parses the config into an input. It does not connect; Connect does.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (*input, error) {
	connection, err := parseConnectionConfig(conf)
	if err != nil {
		return nil, err
	}

	timeBetweenReads, err := conf.FieldDuration("timeBetweenReads")
	if err != nil {
		return nil, err
	}

	if timeBetweenReads <= 0 {
		mgr.Logger().Warnf("invalid timeBetweenReads %v, must be greater than 0. Using default %v.", timeBetweenReads, defaultTimeBetweenReads)
		timeBetweenReads = defaultTimeBetweenReads
	}

	addresses, err := conf.FieldStringList("addresses")
	if err != nil {
		return nil, err
	}

	disableCPUInfo, err := conf.FieldBool("disableCPUInfo")
	if err != nil {
		return nil, err
	}

	batchMaxSize, _ := conf.FieldInt("batchMaxSize")
	if batchMaxSize != 0 {
		mgr.Logger().Warn("The 'batchMaxSize' field is deprecated and ignored. PDU size is now automatically negotiated with the PLC.")
	}

	for _, address := range addresses {
		// Info, not a warning: the old format stays supported until the
		// product meeting agrees to deprecate it (engineering handbook).
		if notice := deprecatedAddressNotice(address); notice != "" {
			mgr.Logger().Info(notice)
		}
	}

	parsedAddresses, err := parseAddresses(addresses)
	if err != nil {
		return nil, err
	}
	parsedAddresses, replaced := dropReplacedOldAddresses(parsedAddresses)
	for _, r := range replaced {
		mgr.Logger().Warnf("Address %q is not read: the unified address %q reads the same bytes and replaces it. Remove %q from the addresses.", r.old, r.unified, r.old)
	}

	flags, err := compatibilityFlags.Parse(conf, mgr.Logger())
	if err != nil {
		return nil, err
	}
	if flags.Enabled(correctCounterTimerReads) {
		useCounterTimerTransport(parsedAddresses)
	} else if reads := multipliedCounterTimerReads(parsedAddresses); len(reads) > 0 {
		mgr.Logger().Warnf("These addresses read a different counter or timer than they name: %s. Set compatibility.correct_counter_timer_reads to true to read the one each address names.", strings.Join(reads, ", "))
	}
	if overlaps := overlappingAddresses(parsedAddresses); len(overlaps) > 0 {
		mgr.Logger().Warnf("These addresses read some of the same memory, and each publishes its own value: %s. Remove one of each pair unless you need both tags.", strings.Join(overlaps, "; "))
	}
	if reads := uncorrectedCounterTimerReads(parsedAddresses); len(reads) > 0 {
		mgr.Logger().Warnf("These addresses read a different counter or timer than they name, and compatibility.correct_counter_timer_reads does not change that: %s. Read a counter or timer as W or I, for example C.W5.", strings.Join(reads, ", "))
	}

	m := &input{
		conn:             connection,
		timeBetweenReads: timeBetweenReads,
		log:              mgr.Logger(),
		addresses:        parsedAddresses,
		disableCPUInfo:   disableCPUInfo,
		newClient:        newGos7Client,
	}

	return m, nil
}

//------------------------------------------------------------------------------

func init() {
	err := service.RegisterBatchInput(
		"s7comm", configSpec,
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			in, err := newInput(conf, mgr)
			if err != nil {
				return nil, err
			}
			return service.AutoRetryNacksBatched(in), nil
		})
	if err != nil {
		panic(err)
	}
}

// Connect opens the connection, builds the batches for the PDU size the PLC
// negotiated and logs the CPU information unless the user turned that off.
func (s *input) Connect(ctx context.Context) error {
	// Benthos calls Connect again after a lost connection without calling
	// Close, and a PLC may allow only one connection.
	s.closeConnection()

	client, err := s.newClient(ctx, s.conn)
	if err != nil {
		s.log.Errorf("Failed to connect to S7 PLC at %s: %v", s.conn.tcpDevice, err)
		return err
	}

	// Build batches using the PDU size negotiated with the PLC
	batches, err := buildReadBatches(s.addresses, client.PDULength())
	if err != nil {
		_ = client.Close()
		return fmt.Errorf("failed to build batches: %w", err)
	}

	s.client = client
	s.log.Infof("Successfully connected to S7 PLC at %s", s.conn.tcpDevice)
	s.batches = batches
	s.log.Infof("Created %d batches for %d addresses (PDU size: %d)", len(s.batches), len(s.addresses), client.PDULength())

	// Fetch and show CPU information, but only if the user has not disabled it
	if !s.disableCPUInfo {
		cpuInfo, err := client.CPUInfo()
		if err != nil {
			s.log.Warnf("Failed to get CPU information: %v", err)
		} else {
			s.log.Infof("CPU Information: %s", cpuInfo)
		}
	}

	return nil
}

// ReadBatch waits timeBetweenReads, reads every batch and returns one message
// per address. A failed request drops the connection and asks for a reconnect;
// an address the PLC refused fails the read and keeps the connection.
func (s *input) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	if s.client == nil {
		return nil, nil, fmt.Errorf("S7Comm client is not initialized")
	}

	// NOTE: this is the wait between reads, not a cycle time: it does not
	// subtract the time the read itself takes.
	err := s.pause(ctx)
	if err != nil {
		return nil, nil, err
	}

	msgs := make(service.MessageBatch, 0)
	for i, b := range s.batches {
		// Create a new batch to read
		batchToRead := make([]dataItem, len(b))
		for i, item := range b {
			batchToRead[i] = item.item
		}

		// Read the batch
		s.log.Debugf("Reading batch %d...", i+1)
		if err := s.client.ReadItems(ctx, batchToRead); err != nil {
			// Try to reconnect and skip this gather cycle to avoid hammering
			// the network if the server is down or under load.
			s.log.Errorf("Failed to read batch %d: %v", i+1, err)
			return nil, nil, service.ErrNotConnected
		}

		// A refused item keeps the bytes of its last good read, or zeros. Failing
		// the read keeps that made-up value from the user. An input error has no
		// per-message form, so the other addresses send nothing either. A refusal
		// is not a lost connection, so this does not return ErrNotConnected.
		for index, item := range batchToRead {
			if item.Err != nil {
				return nil, nil, fmt.Errorf("the PLC refused %s: %w", b[index].address, item.Err)
			}
		}

		// Read the data from the batch and decode it with the decoder of its type
		for _, item := range b {
			value := item.decode(item.item.Data)

			dataAsBytes, err := encodePayload(value)
			if err != nil {
				s.log.Errorf("Failed to encode the value of address %s: %v", item.address, err)
				continue
			}

			// Create a new message with the current state of the buffer
			// Note: Depending on your requirements, you may want to reset the buffer
			// after creating each message or keep accumulating data in it.
			msg := service.NewMessage(dataAsBytes)
			// As ads_unified_address and ads_symbol_name_original: the whole
			// entry, and the address without its options, which fits a topic.
			msg.MetaSet("s7_address", item.location)
			msg.MetaSet("s7_unified_address", item.address)

			// Append the new message to the msgs slice
			msgs = append(msgs, msg)
		}
	}

	return msgs, func(_ context.Context, _ error) error {
		return nil // Acknowledgment handling here if needed
	}, nil
}

// encodePayload quotes a string value as JSON, because tag_processor parses the
// payload as JSON and turns an unquoted numeric string into a number
func encodePayload(value any) ([]byte, error) {
	text, isString := value.(string)
	if !isString {
		return []byte(fmt.Sprintf("%v", value)), nil
	}
	return json.Marshal(text)
}

func (s *input) pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(s.timeBetweenReads):
	}
	return nil
}

// Close ends the connection. Closing without a connection is not an error.
func (s *input) Close(_ context.Context) error {
	s.closeConnection()

	return nil
}

func (s *input) closeConnection() {
	if s.client != nil {
		_ = s.client.Close()
		s.client = nil
	}
}
