// Copyright 2025 UMH Systems GmbH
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

package s7comm_plugin_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/s7comm_plugin"
)

// fakePLC accepts S7 connections on a local port. It confirms the ISO
// connection and answers the PDU negotiation with a PDU size of 240, or with
// an error when refuseHandshake is set. closed receives once for every
// connection the client closes.
type fakePLC struct {
	listener        net.Listener
	refuseHandshake bool
	closed          chan struct{}
	stop            chan struct{}
}

func startFakePLC(refuseHandshake bool) *fakePLC {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())

	plc := &fakePLC{
		listener:        listener,
		refuseHandshake: refuseHandshake,
		closed:          make(chan struct{}, 8),
		stop:            make(chan struct{}),
	}
	DeferCleanup(func() {
		close(plc.stop)
		_ = listener.Close()
	})
	go plc.serve()

	return plc
}

func (p *fakePLC) address() string { return p.listener.Addr().String() }

func (p *fakePLC) serve() {
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		go p.handle(conn)
	}
}

func (p *fakePLC) handle(conn net.Conn) {
	defer conn.Close()
	// A connection the client leaks would block io.Copy below forever.
	go func() {
		<-p.stop
		_ = conn.Close()
	}()

	request := make([]byte, 25)
	if _, err := io.ReadFull(conn, request[:22]); err != nil { // ISO connection request
		return
	}
	isoConfirm := make([]byte, 22)
	copy(isoConfirm, []byte{3, 0, 0, 22, 17, 0xD0})
	if _, err := conn.Write(isoConfirm); err != nil {
		return
	}

	if _, err := io.ReadFull(conn, request); err != nil { // PDU negotiation request
		return
	}
	answer := make([]byte, 27)
	copy(answer, []byte{3, 0, 0, 27, 2, 0xF0, 0x80, 0x32, 3})
	copy(answer[11:13], request[11:13]) // gos7 drops a reply to another PDU reference
	if p.refuseHandshake {
		answer[17] = 0x81 // error class
	} else {
		binary.BigEndian.PutUint16(answer[25:], 240)
	}
	if _, err := conn.Write(answer); err != nil {
		return
	}

	_, _ = io.Copy(io.Discard, conn) // returns when the client closes
	select {
	case <-p.stop:
	default:
		p.closed <- struct{}{}
	}
}

func inputFor(plc *fakePLC, addresses ...string) *s7comm_plugin.S7CommInput {
	parsed, err := s7comm_plugin.ParseAddresses(addresses)
	Expect(err).NotTo(HaveOccurred())

	return &s7comm_plugin.S7CommInput{
		TcpDevice: plc.address(),
		Rack:      0,
		Slot:      1,
		// gos7 closes an idle connection after this timeout as well, so it is
		// long and the waits below are short: only an explicit close passes.
		Timeout:         30 * time.Second,
		Log:             service.MockResources().Logger(),
		ParsedAddresses: parsed,
		DisableCPUInfo:  true,
	}
}

var _ = Describe("S7Comm connection", func() {
	BeforeEach(func() {
		testActive, ok := os.LookupEnv("TEST_S7COMM_UNITTEST")
		if !ok || strings.ToLower(testActive) == "false" {
			Skip("Skipping test: TEST_S7COMM_UNITTEST env variable is not set or is FALSE")
		}
	})

	It("closes the connection when the PLC refuses the PDU negotiation", func() {
		plc := startFakePLC(true)
		input := inputFor(plc, "DB1.W0")

		err := input.Connect(context.Background())

		Expect(err).To(MatchError(ContainSubstring("PDU")))
		Eventually(plc.closed).WithTimeout(2 * time.Second).Should(Receive())
	})

	It("closes the connection when the addresses do not fit the negotiated PDU size", func() {
		plc := startFakePLC(false)
		input := inputFor(plc, "DB1.S0.250")

		err := input.Connect(context.Background())

		Expect(err).To(MatchError(ContainSubstring("exceeds PDU size")))
		Eventually(plc.closed).WithTimeout(2 * time.Second).Should(Receive())
	})

	It("closes the previous connection when it connects again", func() {
		plc := startFakePLC(false)
		input := inputFor(plc, "DB1.W0")
		Expect(input.Connect(context.Background())).To(Succeed())

		// Benthos calls Connect again after a lost connection, without Close.
		Expect(input.Connect(context.Background())).To(Succeed())

		Eventually(plc.closed).WithTimeout(2 * time.Second).Should(Receive())
		Consistently(plc.closed).WithTimeout(200 * time.Millisecond).ShouldNot(Receive())

		Expect(input.Close(context.Background())).To(Succeed())
		Eventually(plc.closed).WithTimeout(2 * time.Second).Should(Receive())
	})
})
