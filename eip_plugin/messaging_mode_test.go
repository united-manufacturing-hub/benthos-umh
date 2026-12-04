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

package eip_plugin_test

import (
	"encoding/binary"
	"log/slog"
	"net"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/types"
	"github.com/redpanda-data/benthos/v4/public/service"

	. "github.com/united-manufacturing-hub/benthos-umh/eip_plugin"
	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// These specs pin messagingMode (ENG-8530): the field that reads tags without
// opening a CIP connection, per C4 of the stack's contracts — values
// connected and unconnected, lowercase, an enum so a typo is rejected at
// startup, and no default, so an unset field stays distinguishable from a
// pinned one. Rung 10 reads an unset field as connected and fail; rung 11
// (ENG-8531) changes only what an unset field does.
//
// The transport is chosen where Connect builds the client, and the client is
// built once and never replaced, so a reconnect keeps the transport: an
// unconnected input must never send a Forward Open, not on the first connect
// and not on a reconnect after a transient read failure — the 1 Hz refusal
// loop of the customer's controller (ENG-8463) comes back the first time the
// unconnected path hiccups otherwise.

var _ = Describe("the messagingMode field", func() {
	DescribeTable("parses its values without collapsing an unset field into a pinned one",
		func(mode, want string) {
			input, err := parseItemsWithMode(mode, oneDintTagYAML)
			Expect(err).NotTo(HaveOccurred())
			Expect(input.MessagingMode).To(Equal(want),
				"an unset field and a pinned one must stay distinguishable, because rung 11 (ENG-8531) changes only what absence does")
		},
		Entry("absent is absence, not connected", "", ""),
		Entry("connected pins the CIP connection", "connected", "connected"),
		Entry("unconnected pins the Unconnected Send transport", "unconnected", "unconnected"),
		Entry("the enum's linting is case-insensitive, so the value is lowercased", "UNCONNECTED", "unconnected"),
	)

	// The enum is what rejects a typo, and it does so where the stream is
	// built: the schema's ParseYAML does not lint, the stream builder does,
	// and a typo read as absence would leave the customer at a controller
	// that refuses every Forward Open with a mode they did not choose.
	It("rejects a typo at startup, in the stream builder's linting", func() {
		builder := service.NewStreamBuilder()
		Expect(builder.SetLoggerYAML("level: none")).To(Succeed())
		err := builder.AddInputYAML(`
ethernetip:
  endpoint: 127.0.0.1
  messagingMode: unconected
  tags:
    - name: dint
      type: int32
`)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("not a valid option"),
			"a typo must be rejected at startup, not read as absence")
	})

	It("builds a stream whose messagingMode is unconnected", func() {
		builder := service.NewStreamBuilder()
		Expect(builder.SetLoggerYAML("level: none")).To(Succeed())
		Expect(builder.AddInputYAML(`
ethernetip:
  endpoint: 127.0.0.1
  messagingMode: unconnected
  tags:
    - name: dint
      type: int32
`)).To(Succeed())
		Expect(builder.AddOutputYAML("drop: {}")).To(Succeed())
	})
})

var _ = Describe("the size check over the configured items", func() {
	// An item known to be too big for an unconnected reply is refused at
	// startup by name; an item the check cannot size — every UDT and
	// Add-On Instruction type, and every string and attribute — starts
	// anyway and fails per read by name, because pinning the field is an
	// explicit decision by someone who can see their tag list, and it must
	// read what fits.
	It("refuses a tag that cannot fit an unconnected reply, by name and with the ceiling", func() {
		_, err := parseUnconnectedItems(`
tags:
  - name: big
    type: arrayofint32
    length: 200
`)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"big" needs about 800 bytes`))
		Expect(err.Error()).To(ContainSubstring("504"))
		Expect(err.Error()).To(ContainSubstring("messagingMode"))
	})

	It("keeps today's behavior for a connected configuration, big tags included", func() {
		for _, mode := range []string{"", "connected"} {
			input, err := parseItemsWithMode(mode, `
tags:
  - name: big
    type: arrayofint32
    length: 200
`)
			Expect(err).NotTo(HaveOccurred(), "mode %q", mode)
			Expect(input.MessagingMode).To(Equal(mode))
		}
	})

	It("starts the items it cannot size, so the pinned mode reads what fits", func() {
		input, err := parseUnconnectedItems(`
attributes:
  - path: "1-1-1"
    type: int32
tags:
  - name: udt
    type: struct
  - name: text
    type: string
  - name: fits
    type: arrayofint32
    length: 126
`)
		Expect(err).NotTo(HaveOccurred(),
			"a tag list of unknown sizes is the customer's own, and refusing it leaves no configuration that reads a UDT without a CIP connection")
		Expect(input).NotTo(BeNil())
	})
})

var _ = Describe("the unconnected transport chosen by the field", func() {
	// The whole input, end to end, driven by the config field: no Forward
	// Open ever leaves it, the connect's device-properties queries go over
	// unconnected Get Attribute Single, the connect says what actually
	// happened — a session, not a CIP connection — and the tags are read
	// over Unconnected Send.
	It("connects, reads and closes without ever opening a CIP connection", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		putIdentityAttributes(srv)
		srv.PutTag(unconnectedTagPath("dint"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
		logs := &logRecords{}

		input, err := parseUnconnectedItemsAt(srv, oneDintTagYAML)
		Expect(err).NotTo(HaveOccurred())
		input.Log = service.NewLoggerFromSlog(slog.New(logs))

		Expect(input.Connect(ctx)).To(Succeed())
		c := newestConn(srv, 1)
		Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeZero(),
			"the unconnected transport opened a CIP connection")
		Expect(c.UnconnectedReads()).To(Equal(5),
			"the device-properties queries did not go over unconnected Get Attribute Single")
		Expect(logs.messages(slog.LevelInfo)).To(ContainElement(
			ContainSubstring("EIP unconnected session established")),
			"the input's log was not captured, so this spec proved nothing")
		Expect(logs.messages(slog.LevelInfo)).NotTo(ContainElement(
			ContainSubstring("EIP connection established")),
			"no CIP connection was established, so the connected line would say what did not happen")

		batch, _, err := input.ReadBatch(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1))
		value, err := batch[0].AsBytes()
		Expect(err).NotTo(HaveOccurred())
		Expect(string(value)).To(Equal("42"))

		Expect(input.Close(ctx)).To(Succeed())
		Expect(c.ForwardCloses()).To(BeZero(),
			"Close sent a Forward Close for a connection that never existed")
		Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed())
	})

	// The defect this spec exists for: a mode that picks the transport once
	// and loses it on a reconnect sends a Forward Open on the first
	// reconnect after a transient read failure, and at a controller that
	// refuses every Forward Open the 1 Hz refusal loop is back. The client
	// is built once and never replaced, and Connect goes through it, so the
	// reconnect re-registers a session instead.
	It("keeps the unconnected transport across a reconnect, and reads again", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		putIdentityAttributes(srv)
		srv.PutTag(unconnectedTagPath("dint"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))

		input, err := parseUnconnectedItemsAt(srv, oneDintTagYAML)
		Expect(err).NotTo(HaveOccurred())

		Expect(input.Connect(ctx)).To(Succeed())
		batch, _, err := input.ReadBatch(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1), "the session read nothing, so this spec proved nothing")

		// the session is gone, as a transport error would leave it — the
		// unconnected client drops its own session when the socket fails,
		// and Disconnect leaves the same state; the input asks Benthos to
		// reconnect
		Expect(input.CIP.Disconnect()).To(Succeed())
		_, _, err = input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected))

		// the reconnect goes through the same client, so it re-registers a
		// session: no Forward Open, on any connection the input ever made
		Expect(input.Connect(ctx)).To(Succeed())
		conns := srv.Conns()
		Expect(conns).To(HaveLen(2), "the reconnect did not open its own connection")
		for i, c := range conns {
			Expect(c.Handle()).NotTo(BeZero(), "connection %d was never registered", i+1)
			Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeZero(),
				"connection %d saw a Forward Open: the reconnect lost the unconnected transport", i+1)
		}
		batch, _, err = input.ReadBatch(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1), "the re-registered session read nothing")

		Expect(input.Close(ctx)).To(Succeed())
	})

	// C3 of the stack's contracts: a reply with general status 0x06 carries
	// data, and is never a value. The over-budget tag is skipped by name
	// through the existing per-tag skip path, with the bytes that fit in the
	// log line for diagnosis, the good tags of the same poll are published,
	// the session survives, and the input does not reconnect for it: a
	// partial transfer is a per-tag failure, not a transport error.
	It("skips a partial transfer by name, with the bytes that fit attached, and never publishes it",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			putIdentityAttributes(srv)
			good := srv.PutTag(unconnectedTagPath("good"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
			// 12345 is 39 30 00 00 little-endian, so the two bytes that fit
			// are 39 30
			partial := srv.PutTag(unconnectedTagPath("partial"), 0xC4, binary.LittleEndian.AppendUint32(nil, 12345))
			partialFault := srv.PartialTagRead(partial, 2)
			logs := &logRecords{}

			input, err := parseUnconnectedItemsAt(srv, `
tags:
  - name: good
    type: int32
  - name: partial
    type: int32
`)
			Expect(err).NotTo(HaveOccurred())
			input.Log = service.NewLoggerFromSlog(slog.New(logs))

			Expect(input.Connect(ctx)).To(Succeed())

			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1), "the partial transfer was published as a value")
			value, err := batch[0].AsBytes()
			Expect(err).NotTo(HaveOccurred())
			Expect(string(value)).To(Equal("42"))
			name, _ := batch[0].MetaGet("eip_tag_name")
			Expect(name).To(Equal("good"))
			Expect(partialFault.Count()).To(Equal(1), "the partial transfer never fired, so this spec proved nothing")

			warns := logs.messages(slog.LevelWarn)
			Expect(warns).To(ContainElement(And(
				ContainSubstring("Skipping partial"),
				ContainSubstring("0x06"),
				ContainSubstring("39 30"),
			)), "the skip log does not name the tag, its status and the bytes that fit; got %v", warns)

			// the session survived the refusal, and the next poll reads the
			// good tag and skips the partial one again
			Expect(input.CIP.Connected()).To(BeTrue())
			batch, _, err = input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1))
			Expect(good).NotTo(BeNil())
			Expect(partialFault.Count()).To(Equal(2))

			Expect(input.Close(ctx)).To(Succeed())
		})
})

var _ = Describe("the error of a refused Forward Open", func() {
	// The problem this rung solves is not only that the input cannot read a
	// controller that refuses every Forward Open, but that its error does
	// not mention that a way exists. The error names the field, the
	// controller's status, and the ceiling the field costs — and it does so
	// only for a refusal: a dial failure or a RegisterSession failure
	// during a plant restart must not carry advice about a mode that needs
	// the session too.
	It("names messagingMode, the controller's status and the ceiling", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
		input := inputAt(srv)

		err := input.Connect(ctx)
		Expect(err).To(MatchError(ContainSubstring("bad status on response status: Connection failure")),
			"the controller's own status must stay in the error")
		Expect(err).To(MatchError(ContainSubstring("messagingMode: unconnected")),
			"the error must name the field that reads the same controller without a CIP connection")
		Expect(err).To(MatchError(ContainSubstring("504")),
			"the error must name the ceiling the field costs")
		Expect(refuse.Count()).To(Equal(2), "the refusal never fired, so this spec proved nothing")

		Expect(input.Close(ctx)).To(Succeed())
	})

	It("names the field for a pinned connected configuration too", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		srv.RefuseForwardOpen(0x01, 0, 0x0100)

		input, err := parseItemsWithMode("connected", oneDintTagYAML)
		Expect(err).NotTo(HaveOccurred())
		input.Controller.IpAddress = srv.Host()
		input.Controller.Port = srv.Port()

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("messagingMode: unconnected")))
	})

	DescribeTable("carries no advice for the failures a mode cannot fix",
		func(ctx SpecContext, arm func(*faulteip.Server) *faulteip.Fault, wantErr types.GomegaMatcher) {
			srv := faulteip.New(GinkgoT())
			arm(srv)
			input := inputAt(srv)

			err := input.Connect(ctx)
			Expect(err).To(MatchError(wantErr))
			Expect(err.Error()).NotTo(ContainSubstring("messagingMode"),
				"a failure before the CIP connection is not a refusal, and advice about a mode that fails the same way is noise")
		},
		Entry("no answer to RegisterSession", (*faulteip.Server).NeverAnswerRegisterSession, ContainSubstring("cannot get connect response")),
		// A socket the PLC closed ends the read with EOF or with a connection
		// reset, depending on whether its FIN or its RST wins the race; both
		// are a closed socket, and neither is a timeout or a hang.
		Entry("the PLC closes the socket on Forward Open", (*faulteip.Server).DropOnForwardOpen,
			Or(ContainSubstring("EOF"), ContainSubstring("connection reset by peer"))),
		Entry("no answer to Forward Open", (*faulteip.Server).NeverAnswerForwardOpen, ContainSubstring("i/o timeout")),
	)

	It("carries no advice for a failed dial", func(ctx SpecContext) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		addr := ln.Addr().(*net.TCPAddr)
		Expect(ln.Close()).To(Succeed())

		input, err := parseItemsWithMode("connected", oneDintTagYAML)
		Expect(err).NotTo(HaveOccurred())
		input.Controller.IpAddress = addr.IP.String()
		input.Controller.Port = uint(addr.Port)

		err = input.Connect(ctx)
		Expect(err).To(MatchError(ContainSubstring("cannot connect to controller")))
		Expect(err.Error()).NotTo(ContainSubstring("messagingMode"),
			"a bridge that is still booting does not need advice about messaging modes")
	})
})

// oneDintTagYAML is one int32 tag: the smallest item list the input accepts.
const oneDintTagYAML = `
tags:
  - name: dint
    type: int32
`

// parseUnconnectedItems parses an ethernetip config whose messagingMode is
// unconnected and whose items come from itemsYAML, and returns the input.
func parseUnconnectedItems(itemsYAML string) (*EIPInput, error) {
	GinkgoHelper()

	return parseItemsWithMode("unconnected", itemsYAML)
}

// parseItemsWithMode parses an ethernetip config with messagingMode set to
// mode ("" leaves the field out entirely, so absence stays absence) and items
// from itemsYAML.
func parseItemsWithMode(mode string, itemsYAML string) (*EIPInput, error) {
	GinkgoHelper()

	conf := "endpoint: 127.0.0.1\npollRate: 1000\n"
	if mode != "" {
		conf += "messagingMode: " + mode + "\n"
	}
	conf += itemsYAML

	env := service.NewEnvironment()
	parsedConf, err := EthernetIPConfigSpec.ParseYAML(conf, env)
	if err != nil {
		return nil, err
	}

	input, err := NewEthernetIPInput(parsedConf, service.MockResources())
	if err != nil {
		return nil, err
	}

	eip := GetUnderlyingEIPInputForTest(input)
	eip.SetSocketTimeout(socketTimeout)
	eip.PollRate = 0

	return eip, nil
}

// parseUnconnectedItemsAt parses an unconnected ethernetip config whose
// endpoint is the faulteip server, and returns the input ready to connect.
func parseUnconnectedItemsAt(srv *faulteip.Server, itemsYAML string) (*EIPInput, error) {
	GinkgoHelper()

	input, err := parseUnconnectedItems(itemsYAML)
	if err != nil {
		return nil, err
	}
	input.Controller.IpAddress = srv.Host()
	input.Controller.Port = srv.Port()

	return input, nil
}
