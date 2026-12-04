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
	"fmt"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

const defaultTimeBetweenReads = time.Second

//------------------------------------------------------------------------------

// S7CommInput struct defines the structure for our custom Benthos input plugin.
type S7CommInput struct {
	TcpDevice        string
	Rack             int
	Slot             int
	TimeBetweenReads time.Duration
	Timeout          time.Duration
	Client           Client
	Log              *service.Logger
	ParsedAddresses  []S7DataItemWithAddressAndConverter   // All parsed addresses (before batching)
	Batches          [][]S7DataItemWithAddressAndConverter // Batches calculated after connect with actual PDU
	DisableCPUInfo   bool

	// newClient opens the connection. It is the gos7 adapter unless a test sets another.
	newClient clientFactory
}

// S7CommConfigSpec defines the configuration options available for the S7CommInput plugin.
// It outlines the required information to establish a connection with the PLC and the data to be read.
var S7CommConfigSpec = service.NewConfigSpec().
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
		Description("S7 memory addresses to read. Addresses are automatically batched to respect "+
			"protocol limits (max 20 per request) and PDU size. "+
			"Format: DB<n>.<type><offset>[.extra] for data blocks, AREA.<type><offset>[.extra] for others. "+
			"Areas: DB (data block, requires block number), MK (marker), PE (input), PA (output), C (counter), T (timer). "+
			"Types: X (bit), B (byte), W (word), DW (dword), I (int), DI (dint), R (real), DT (datetime), C (char), S (string). "+
			"For bits (X), add bit number 0-7. For strings (S), add max length.").
		Examples([]string{"DB1.DW20"}, []string{"DB1.X5.2"}, []string{"MK.W0"}, []string{"PE.W0", "PA.W0"}))

// newS7CommInput is the constructor function for S7CommInput. It parses the plugin configuration,
// establishes a connection with the S7 PLC, and initializes the input plugin instance.
func newS7CommInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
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
		if warning := deprecatedAddressWarning(address); warning != "" {
			mgr.Logger().Warn(warning)
		}
	}

	parsedAddresses, err := ParseAddresses(addresses)
	if err != nil {
		return nil, err
	}

	m := &S7CommInput{
		TcpDevice:        connection.tcpDevice,
		Rack:             connection.rack,
		Slot:             connection.slot,
		TimeBetweenReads: timeBetweenReads,
		Log:              mgr.Logger(),
		ParsedAddresses:  parsedAddresses,
		Timeout:          connection.timeout,
		DisableCPUInfo:   disableCPUInfo,
	}

	return service.AutoRetryNacksBatched(m), nil
}

//------------------------------------------------------------------------------

func init() {
	err := service.RegisterBatchInput(
		"s7comm", S7CommConfigSpec,
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			return newS7CommInput(conf, mgr)
		})
	if err != nil {
		panic(err)
	}
}

func (s *S7CommInput) Connect(ctx context.Context) error {
	// Benthos calls Connect again after a lost connection without calling
	// Close, and a PLC may allow only one connection.
	s.closeConnection()

	newClient := s.newClient
	if newClient == nil {
		newClient = newGos7Client
	}

	client, err := newClient(ctx, connectionConfig{tcpDevice: s.TcpDevice, rack: s.Rack, slot: s.Slot, timeout: s.Timeout})
	if err != nil {
		s.Log.Errorf("Failed to connect to S7 PLC at %s: %v", s.TcpDevice, err)
		return err
	}

	// Build batches using the PDU size negotiated with the PLC
	batches, err := BuildBatches(s.ParsedAddresses, client.PDULength())
	if err != nil {
		_ = client.Close()
		return fmt.Errorf("failed to build batches: %w", err)
	}

	s.Client = client
	s.Log.Infof("Successfully connected to S7 PLC at %s", s.TcpDevice)
	s.Batches = batches
	s.Log.Infof("Created %d batches for %d addresses (PDU size: %d)", len(s.Batches), len(s.ParsedAddresses), client.PDULength())

	// Fetch and show CPU information, but only if the user has not disabled it
	if !s.DisableCPUInfo {
		cpuInfo, err := client.CPUInfo()
		if err != nil {
			s.Log.Warnf("Failed to get CPU information: %v", err)
		} else {
			s.Log.Infof("CPU Information: %s", cpuInfo)
		}
	}

	return nil
}

func (s *S7CommInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	if s.Client == nil {
		return nil, nil, fmt.Errorf("S7Comm client is not initialized")
	}

	// NOTE: this is the wait between reads, not a cycle time: it does not
	// subtract the time the read itself takes.
	err := s.pause(ctx)
	if err != nil {
		return nil, nil, err
	}

	msgs := make(service.MessageBatch, 0)
	for i, b := range s.Batches {
		// Create a new batch to read
		batchToRead := make([]Item, len(b))
		for i, item := range b {
			batchToRead[i] = item.Item
		}

		// Read the batch
		s.Log.Debugf("Reading batch %d...", i+1)
		if err := s.Client.ReadItems(ctx, batchToRead); err != nil {
			// Try to reconnect and skip this gather cycle to avoid hammering
			// the network if the server is down or under load.
			s.Log.Errorf("Failed to read batch %d: %v", i+1, err)
			return nil, nil, service.ErrNotConnected
		}

		// A refused item keeps the bytes of its last good read, or zeros. Failing
		// the read keeps that made-up value from the user. An input error has no
		// per-message form, so the other addresses send nothing either. A refusal
		// is not a lost connection, so this does not return ErrNotConnected.
		for index, item := range batchToRead {
			if item.Err != nil {
				return nil, nil, fmt.Errorf("the PLC refused %s: %w", b[index].Address, item.Err)
			}
		}

		// Read the data from the batch and convert it using the converter function
		for _, item := range b {
			// Execute the converter function to get the converted data
			convertedData := item.ConverterFunc(item.Item.Data)

			// Convert any type of convertedData to a string.
			// The fmt.Sprintf function is used here for its ability to handle various types gracefully.
			dataAsString := fmt.Sprintf("%v", convertedData)

			// Convert the string representation to a []byte
			dataAsBytes := []byte(dataAsString)

			// Create a new message with the current state of the buffer
			// Note: Depending on your requirements, you may want to reset the buffer
			// after creating each message or keep accumulating data in it.
			msg := service.NewMessage(dataAsBytes)
			msg.MetaSet("s7_address", item.Address)

			// Append the new message to the msgs slice
			msgs = append(msgs, msg)
		}
	}

	return msgs, func(_ context.Context, _ error) error {
		return nil // Acknowledgment handling here if needed
	}, nil
}

func (s *S7CommInput) pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(s.TimeBetweenReads):
	}
	return nil
}

func (s *S7CommInput) Close(_ context.Context) error {
	s.closeConnection()

	return nil
}

func (s *S7CommInput) closeConnection() {
	if s.Client != nil {
		_ = s.Client.Close()
		s.Client = nil
	}
}
