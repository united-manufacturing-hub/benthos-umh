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
	"context"
	"encoding/binary"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/types"
	"github.com/redpanda-data/benthos/v4/public/service"

	. "github.com/united-manufacturing-hub/benthos-umh/eip_plugin"
	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// These specs pin messagingMode: values connected and unconnected,
// lowercase, an enum so a typo is rejected at startup, and no default, so an
// unset field, which walks the two transports, stays distinguishable from a
// pinned one.
//
// A pinned transport keeps its client across reconnects: an unconnected
// input must never send a Forward Open, not on the first connect and not on
// a reconnect after a transient read failure.

var _ = Describe("the messagingMode field", func() {
	DescribeTable("parses its values without collapsing an unset field into a pinned one",
		func(mode, want string) {
			input, err := parseItemsWithMode(mode, oneDintTagYAML)
			Expect(err).NotTo(HaveOccurred())
			Expect(input.MessagingMode).To(Equal(want),
				"an unset field and a pinned one must stay distinguishable, because only an unset field walks")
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

	// The lint is case-insensitive, so an uppercase value passes it; the
	// constructor must then read it as unconnected, which the size check
	// shows: only the unconnected transport refuses a 200-DINT array.
	It("reads an uppercase value that passed the stream builder's linting as unconnected", func(ctx SpecContext) {
		builder := service.NewStreamBuilder()
		Expect(builder.SetLoggerYAML("level: none")).To(Succeed())
		Expect(builder.AddInputYAML(`
ethernetip:
  endpoint: 127.0.0.1
  messagingMode: UNCONNECTED
  tags:
    - name: big
      type: arrayofint32
      length: 200
`)).To(Succeed(), "the lint rejected an uppercase value")
		Expect(builder.AddOutputYAML("drop: {}")).To(Succeed())

		stream, err := builder.Build()
		Expect(err).NotTo(HaveOccurred())

		// the stream constructs its input when it runs, and a constructor
		// error ends the run
		runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		Expect(stream.Run(runCtx)).To(MatchError(ContainSubstring(`"big" needs 800 bytes`)),
			"the uppercase value did not reach the constructor as unconnected")
	})

	It("rejects an explicit empty value, which is not the same as leaving the field out", func() {
		env := service.NewEnvironment()
		parsedConf, err := EthernetIPConfigSpec.ParseYAML("endpoint: 127.0.0.1\nmessagingMode: \"\"\n"+oneDintTagYAML, env)
		Expect(err).NotTo(HaveOccurred())

		_, err = NewEthernetIPInput(parsedConf, service.MockResources())
		Expect(err).To(MatchError(ContainSubstring(`unsupported messagingMode ""`)))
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

	// The field's description is its user-facing documentation, and the
	// size check cannot size four kinds of item: a user-defined type, an
	// Add-On Instruction, a string and an attribute. The walk of an unset
	// field refuses to descend for each of them, so a reader whose config
	// carries a string — an ordinary tag — has to be able to expect from
	// the description that the input never walks: naming only the first
	// two left the docs promising less than the code refuses.
	It("describes every kind of item the size check cannot size", func() {
		for _, kind := range []string{
			"user-defined type", "Add-On Instruction", "string", "attribute",
		} {
			Expect(MessagingModeDescription).To(ContainSubstring(kind),
				"the description does not name a %s, which the size check cannot size and the walk refuses to switch for", kind)
		}
	})
})

var _ = Describe("the size check over the configured items", func() {
	// An item known to be too big for an unconnected reply is refused at
	// startup by name; an item the check cannot size (a user-defined type,
	// an Add-On Instruction, a STRING or an attribute) starts anyway and
	// fails per read by name.
	It("refuses a tag that cannot fit an unconnected reply, by name and with the budget", func() {
		_, err := parseUnconnectedItems(`
tags:
  - name: big
    type: arrayofint32
    length: 200
`)
		Expect(err).To(HaveOccurred())
		Expect(err).To(MatchError(`messagingMode: unconnected reads at most 498 bytes of data per tag, because an unconnected reply is at most 504 bytes including its headers, and "big" needs 800 bytes: read it over a CIP connection instead (leave messagingMode unset or set it to connected), or take it out of the list`))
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
    length: 124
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

	// A reply with general status 0x06 carries the data that fit, and is
	// never a value: the tag is skipped by name with those bytes in the log
	// line, the good tags of the same poll are published, and the session
	// survives.
	It("skips a partial transfer by name, with the bytes that fit attached, and never publishes it",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			putIdentityAttributes(srv)
			srv.PutTag(unconnectedTagPath("good"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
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
			drops := &dropCounter{}
			input.Drops = drops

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
			name, _ = batch[0].MetaGet("eip_tag_name")
			Expect(name).To(Equal("good"), "the second poll did not publish the good tag")
			Expect(partialFault.Count()).To(Equal(2))

			// one dropped read per poll, in a poll that published the other
			// tag: Benthos's received counter counts only the published
			// messages, so the count here is the only metric that says a
			// read failed. The reason says the input counted the skip itself.
			Expect(drops.of("skipped_read")).To(Equal(int64(2)),
				"the input did not count one dropped read per poll")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// When every read of a poll fails with a status the controller answered,
	// the session works and a reconnect would get the same answers, so the
	// input keeps it: each poll skips the tag by name and returns an empty
	// batch, which Benthos follows with another ReadBatch.
	It("keeps the session when the only tag fails with a partial transfer every poll", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		putIdentityAttributes(srv)
		partial := srv.PutTag(unconnectedTagPath("partial"), 0xC4, binary.LittleEndian.AppendUint32(nil, 12345))
		partialFault := srv.PartialTagRead(partial, 2)
		logs := &logRecords{}

		input, err := parseUnconnectedItemsAt(srv, `
tags:
  - name: partial
    type: int32
`)
		Expect(err).NotTo(HaveOccurred())
		input.Log = service.NewLoggerFromSlog(slog.New(logs))
		drops := &dropCounter{}
		input.Drops = drops
		Expect(input.Connect(ctx)).To(Succeed())

		const polls = 3
		for poll := 1; poll <= polls; poll++ {
			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred(), "poll %d asked Benthos to reconnect", poll)
			Expect(batch).To(BeEmpty(), "poll %d published the partial transfer", poll)
			Expect(input.CIP.Connected()).To(BeTrue(), "poll %d dropped the session", poll)
		}
		Expect(partialFault.Count()).To(Equal(polls), "the partial transfer did not fire every poll, so this spec proved nothing")

		conns := srv.Conns()
		Expect(conns).To(HaveLen(1), "the input registered a new session for a tag the controller answered")
		Expect(conns[0].Handle()).NotTo(BeZero())

		skips := 0
		for _, msg := range logs.messages(slog.LevelWarn) {
			if strings.Contains(msg, "Skipping partial") && strings.Contains(msg, "0x06") {
				skips++
			}
		}
		Expect(skips).To(Equal(polls), "the tag was not skipped by name on every poll")
		Expect(logs.messages(slog.LevelWarn)).NotTo(ContainElement(ContainSubstring("requesting reconnect")))

		// the poll returns an empty batch as a success, so Benthos counts
		// neither a received message nor a lost connection: the drops the
		// input counts are the only metric that says data was left out
		Expect(drops.of("skipped_read")).To(Equal(int64(polls)),
			"the input did not count one dropped read per poll")

		Expect(input.Close(ctx)).To(Succeed())
	})

	// The empty batch is a success, so Benthos calls ReadBatch again after
	// its read backoff: the input's own pause is what paces a controller that
	// refuses every read at the configured pollRate. Two polls in a row keep
	// the spec valid when ENG-8665 moves the pause to the start of a poll:
	// one pollRate passes before the second returns either way.
	It("waits one pollRate before it returns the empty batch of a poll whose every read failed",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			putIdentityAttributes(srv)
			partial := srv.PutTag(unconnectedTagPath("partial"), 0xC4, binary.LittleEndian.AppendUint32(nil, 12345))
			partialFault := srv.PartialTagRead(partial, 2)

			input, err := parseUnconnectedItemsAt(srv, `
tags:
  - name: partial
    type: int32
`)
			Expect(err).NotTo(HaveOccurred())
			Expect(input.Connect(ctx)).To(Succeed())

			input.PollRate = 200 * time.Millisecond
			start := time.Now()
			for range 2 {
				batch, _, err := input.ReadBatch(ctx)
				Expect(err).NotTo(HaveOccurred(), "a refused poll asked Benthos to reconnect")
				Expect(batch).To(BeEmpty(), "a refused poll published a message")
			}
			Expect(time.Since(start)).To(BeNumerically(">=", input.PollRate),
				"two refused polls ran inside one pollRate, so the input does not pace them")
			Expect(partialFault.Count()).To(Equal(2), "the partial transfer never fired, so this spec proved nothing")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// A user-defined type is not sized at startup, so one that does not fit
	// starts and fails each read by name, while the other tags publish.
	It("starts an unsizeable struct tag and skips it by name when it does not fit", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		putIdentityAttributes(srv)
		srv.PutTag(unconnectedTagPath("good"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
		// a structure's type word is 0x02A0, followed by the structure
		// handle and the structure's bytes
		udt := srv.PutTag(unconnectedTagPath("udt"), 0x02A0,
			[]byte{0x34, 0x12, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08})
		udtFault := srv.PartialTagRead(udt, 4)
		logs := &logRecords{}

		input, err := parseUnconnectedItemsAt(srv, `
tags:
  - name: good
    type: int32
  - name: udt
    type: struct
`)
		Expect(err).NotTo(HaveOccurred(), "a struct tag cannot be sized at startup, so it must start")
		input.Log = service.NewLoggerFromSlog(slog.New(logs))
		Expect(input.Connect(ctx)).To(Succeed())

		for poll := 1; poll <= 2; poll++ {
			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1), "poll %d published the truncated struct", poll)
			name, _ := batch[0].MetaGet("eip_tag_name")
			Expect(name).To(Equal("good"))
		}
		Expect(udtFault.Count()).To(Equal(2), "the partial transfer never fired, so this spec proved nothing")
		Expect(logs.messages(slog.LevelWarn)).To(ContainElement(And(
			ContainSubstring("Skipping udt"),
			ContainSubstring("0x06"),
		)), "the struct tag was not skipped by name with its status")
		Expect(srv.Conns()).To(HaveLen(1))

		Expect(input.Close(ctx)).To(Succeed())
	})
})

var _ = Describe("the error of a refused Forward Open", func() {
	// The error of a refused Forward Open says that unconnected messaging
	// exists. Only a refusal carries the hint: a dial or RegisterSession
	// failure would fail an unconnected read too.
	It("names messagingMode, the controller's status and the budget", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
		input := inputAt(srv)

		err := input.Connect(ctx)
		Expect(err).To(MatchError(ContainSubstring("bad status on response status: Connection failure")),
			"the controller's own status must stay in the error")
		Expect(err).To(MatchError(ContainSubstring("additional status 0x0100")),
			"the controller's additional status says why it refused, so it must stay in the error too")
		Expect(err).To(MatchError(HaveSuffix(". The controller refused to open a CIP connection. If it refuses every connection, it may still be readable without one: set messagingMode: unconnected, which returns at most 498 bytes of data per tag (504 bytes including its headers).")),
			"the hint must follow the controller's status, name the field and the budget it costs")
		Expect(refuse.Count()).To(Equal(1), "the refusal never fired, so this spec proved nothing")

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
		Entry("encapsulation error on Forward Open", (*faulteip.Server).FailForwardOpenEncapsulation,
			ContainSubstring("forward open failed. status: 3")),
		Entry("Forward Open reply cut short", (*faulteip.Server).TruncateForwardOpenReply,
			ContainSubstring("error deserializing forward open response content")),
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

// A code review of the gologix fork asked for a spec that arms a tag-read
// refusal with additional status 0x0100 on a connected session and asserts
// "additional status 0x0100" in the read's error, as a spec that fails on
// the upstream driver and passes on the fork. Measured, that spec fails on
// both drivers identically, because neither fact it relies on holds:
//
//   - the fork (go.mod's replace, v0.44.0-umh.2) carries the additional
//     status words only on a refused Forward Open, where gologix wraps the
//     reply in a CIPError. A connected read's refusal error, "read of <tag>
//     returned status <status>", is upstream's, byte for byte: the fork's
//     read.go does not differ from v0.44.0-beta.
//   - faulteip's RefuseTagRead answers only an unconnected Read Tag, and its
//     connected handler answers every connected service with a stub status
//     0x08 and no additional words, so the armed refusal never fires on a
//     connected read, and the stub reply is shorter than the header gologix
//     reads, so the read ends in a parse error before the driver sees a status.
//
// This spec pins what does happen instead, so the day either fact changes
// - the fork carrying the words on a read, or faulteip refusing a connected
// one - it fails and asks to be rewritten as the review's spec.
var _ = Describe("a tag read the controller answers with an error on a connected session", func() {
	It("skips the tag by name without any additional status, and asks to reconnect",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			dint := srv.PutTag(unconnectedTagPath("dint"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
			// armed exactly as the review proposes: a tag-read refusal with
			// additional status 0x0100, on a session that Forward Open accepted
			refuse := srv.RefuseTagRead(dint, 0x01, 0x0100)
			logs := &logRecords{}
			drops := &dropCounter{}

			input, err := parseItemsWithMode("connected", oneDintTagYAML)
			Expect(err).NotTo(HaveOccurred())
			input.Controller.IpAddress = srv.Host()
			input.Controller.Port = srv.Port()
			input.Log = service.NewLoggerFromSlog(slog.New(logs))
			input.Drops = drops

			Expect(input.Connect(ctx)).To(Succeed())
			c := newestConn(srv, 1)
			Expect(c.CIPConnections()).To(Equal(1), "the session is a CIP connection, not an unconnected one")
			requestsBefore := c.ConnectedRequests()

			batch, _, err := input.ReadBatch(ctx)
			Expect(err).To(MatchError(service.ErrNotConnected),
				"gologix's read error is text, so the input cannot tell a controller reply from a broken session and must ask Benthos to reconnect")
			Expect(batch).To(BeEmpty())
			// gologix queries the controller's firmware over the connection before
			// the Read Tag itself, so more than the connect's requests arrive
			Expect(c.ConnectedRequests()).To(BeNumerically(">", requestsBefore),
				"the tag read went over the CIP connection")
			Expect(refuse.Fired()).To(BeFalse(),
				"faulteip refuses only an unconnected Read Tag; the day it refuses a connected one, rewrite this spec as the review asked")
			Expect(drops.of("skipped_read")).To(Equal(int64(1)), "the skipped read was not counted under its own reason")

			warns := logs.messages(slog.LevelWarn)
			Expect(warns).To(ContainElement(And(
				ContainSubstring("Skipping dint"),
				// faulteip's connected stub reply is shorter than the header
				// gologix reads, so the driver reports the reply it could not
				// parse, and that text is what reaches the skip line
				ContainSubstring("problem reading item 2's header"),
			)), "the skip line must name the tag and carry the driver's error; got %v", warns)
			for _, line := range logs.messages(slog.LevelDebug) {
				Expect(line).NotTo(ContainSubstring("additional status"),
					"the fork carries the additional status words only on a refused Forward Open, which the Forward Open spec above pins; they must not appear in a connected read")
			}
		})
})

// dropCounter records the drops the input counts, per reason, so a spec
// can assert both the count and which branch of the input did the counting:
// Benthos's own received counter counts only the messages a poll publishes,
// so without the input's counter no metric says a read was dropped.
type dropCounter struct {
	n atomic.Int64

	mu        sync.Mutex
	perReason map[string]int64
}

func (c *dropCounter) Incr(count int64, labelValues ...string) {
	c.n.Add(count)

	reason := ""
	if len(labelValues) > 0 {
		reason = labelValues[0]
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.perReason == nil {
		c.perReason = make(map[string]int64)
	}
	c.perReason[reason] += count
}

// of returns the drops counted with the given reason.
func (c *dropCounter) of(reason string) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.perReason[reason]
}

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
	// the counter the nil guards count through: the drop specs assign
	// their own Drops, so without this check nothing pins the constructor
	// to register messages_dropped
	Expect(eip.Drops).NotTo(BeNil(), "NewEthernetIPInput did not register messages_dropped")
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
