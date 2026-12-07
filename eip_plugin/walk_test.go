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
	"fmt"
	"log/slog"
	"net"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	. "github.com/united-manufacturing-hub/benthos-umh/eip_plugin"
	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// These specs pin the walk an unset messagingMode takes: the input tries the
// CIP connection, and a controller that keeps refusing it is read over
// Unconnected Send instead — no Forward Open, one request per tag, at most
// 498 bytes of data per reply (504 bytes including its headers).
//
// A descent is counted in refused connect attempts, called passes below,
// counted only from a refusal that carried a CIP status and reset only by a
// granted Forward Open. The climb back is counted in polls on the
// unconnected transport, an interval that doubles after each refused climb
// (walk.go). Each Forward Open at a
// controller short of connections is a doomed request, and each landing
// message is meant to make someone act.

// walkInputAt parses an ethernetip config with messagingMode left unset —
// the walk — whose items come from itemsYAML and whose endpoint is the
// faulteip server. PollRate is 0 (parseItemsWithMode), so the retry loop's
// refusal pacing commits no wait and the specs stay quick.
func walkInputAt(srv *faulteip.Server, itemsYAML string, logs *logRecords) *EIPInput {
	GinkgoHelper()

	input, err := parseItemsWithMode("", itemsYAML)
	Expect(err).NotTo(HaveOccurred(),
		"the walk config is the plainest one there is, so a parse failure is the spec's own")
	input.Controller.IpAddress = srv.Host()
	input.Controller.Port = srv.Port()
	if logs != nil {
		input.Log = service.NewLoggerFromSlog(slog.New(logs))
	}

	return input
}

// serveDint puts the identity attributes the connect queries and one int32
// tag that fits an unconnected reply, so both transports can read it.
func serveDint(srv *faulteip.Server) {
	putIdentityAttributes(srv)
	srv.PutTag(unconnectedTagPath("dint"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
}

// forwardOpens returns how many Forward Opens of either size every
// connection the server saw carried in total.
func forwardOpens(conns []*faulteip.Conn) int {
	total := 0
	for _, c := range conns {
		total += c.LargeForwardOpens() + c.ForwardOpens()
	}

	return total
}

// unconnectedAttempts returns how many connections carried unconnected
// reads, which is how the specs tell a pass that attempted the unconnected
// transport from one that attempted a Forward Open.
func unconnectedAttempts(conns []*faulteip.Conn) int {
	attempts := 0
	for _, c := range conns {
		if c.UnconnectedReads() > 0 {
			attempts++
		}
	}

	return attempts
}

// landings returns the log lines the input wrote about landing below the
// connected transport. It does not exclude descentRecordMarker, unlike
// allLandings: the descent's record carries the same "unconnected
// messaging" phrase, so a record logged at warn level or above would show
// up here and fail the specs that expect only the landing warning.
func landings(logs *logRecords) []string {
	var found []string
	for _, msg := range logs.messages(slog.LevelWarn) {
		if strings.Contains(msg, "unconnected messaging") {
			found = append(found, msg)
		}
	}

	return found
}

// descentRecordMarker is the phrase every descent record carries and no
// landing message does, so the two kinds of line can be told apart in a
// captured log: the descent's record is said at the switch itself, before
// any poll, while a landing message is said on one.
const descentRecordMarker = "its next connect reads without a CIP connection"

// descentRecords returns the log lines the input wrote at a descent, at
// the moment of the switch itself (walkRefused), which no poll needs to
// run, at level or above. See landingMessage for the lines a poll owes.
func descentRecords(logs *logRecords, level slog.Level) []string {
	var found []string
	for _, msg := range logs.messages(level) {
		if strings.Contains(msg, descentRecordMarker) {
			found = append(found, msg)
		}
	}

	return found
}

// allLandings returns the log lines the input wrote about landing below
// the connected transport at any level: the first landing of a run of
// refusals warns, and later ones are logged at debug level. The descent's
// own record of the switch (descentRecords) is not a landing message, so
// it is not counted here.
func allLandings(logs *logRecords) []string {
	var found []string
	for _, msg := range logs.messages(slog.LevelDebug) {
		if strings.Contains(msg, "unconnected messaging") && !strings.Contains(msg, descentRecordMarker) {
			found = append(found, msg)
		}
	}

	return found
}

// pollStep is one poll of a counter spec: what the poll meets.
type pollStep int

const (
	// deliver reads every tag
	deliver pollStep = iota
	// partial reads one tag and meets a CIP path error for the other
	partial
	// empty meets a CIP path error for every tag
	empty
	// drop finds the session gone
	drop
)

// twoDintTagsYAML is two int32 tags, so a poll can deliver one and fail the
// other.
const twoDintTagsYAML = `
tags:
  - name: dint
    type: int32
  - name: other
    type: int32
`

var _ = Describe("the walk of an unset messagingMode", func() {
	// A controller that answers the Forward Open is the ordinary customer,
	// and the walk owes them silence: the transport below is a way out of a
	// refusing controller, and mentioning it at a healthy one is noise.
	// faulteip answers every connected request with service not supported,
	// so the poll's per-tag reads fail through the skip path and the input
	// asks the pipeline to reconnect — which the walk must survive on the
	// CIP connection: a granted connect is not a refusal, and a read
	// failure is not a pass.
	It("stays on the CIP connection at a controller that answers it, and says nothing about transports",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			logs := &logRecords{}
			input := walkInputAt(srv, oneDintTagYAML, logs)

			Expect(input.Connect(ctx)).To(Succeed())
			c := newestConn(srv, 1)
			Expect(c.LargeForwardOpens()).To(Equal(1),
				"the walk did not offer the CIP connection first")
			Expect(c.UnconnectedReads()).To(BeZero(),
				"a controller that answered the Forward Open was read without a connection")

			_, _, err := input.ReadBatch(ctx)
			Expect(err).To(MatchError(service.ErrNotConnected),
				"faulteip serves no connected read, so the poll cannot deliver; the spec needs only the reconnect that failure asks for")
			Expect(input.Connect(ctx)).To(Succeed())
			c = newestConn(srv, 2)
			Expect(c.LargeForwardOpens()).To(Equal(1),
				"a read failure walked the input off the CIP connection that answers it")
			Expect(c.UnconnectedReads()).To(BeZero(),
				"a read failure descended the walk")
			Expect(landings(logs)).To(BeEmpty(),
				"a working bridge said something about transports")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// One descent per pass, from the second refusal onward: a controller
	// that refuses a single Forward Open during a resource spike is not
	// dropped to the unconnected transport for the life of the process. The
	// second refusal switches the transport and the pass after that reads
	// over it — the refused attempt's socket is already closed, so the
	// descent opens a second TCP connection and a second RegisterSession,
	// which is the controller's to spare, not the walk's to hide.
	It("descends on the second refused pass, is accepted on its identity reads over the new transport, and says so once",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			refuse := srv.RefuseForwardOpen(0x01, 0, 0x031C)
			logs := &logRecords{}
			input := walkInputAt(srv, oneDintTagYAML, logs)

			// pass one: the first refusal never descends
			Expect(input.Connect(ctx)).To(MatchError(
				ContainSubstring("the controller refused to open a CIP connection")))
			Expect(refuse.Count()).To(Equal(1),
				"the first refusal answered more than the one Forward Open of its pass, so this spec proved nothing")
			Expect(unconnectedAttempts(srv.Conns())).To(BeZero(),
				"the first refusal descended: one descent per pass, from the second refusal onward")

			// pass two: the second refusal descends, and the pass itself
			// still fails — the descent is between passes, not inside one
			Expect(input.Connect(ctx)).To(MatchError(
				ContainSubstring("the controller refused to open a CIP connection")))
			Expect(refuse.Count()).To(Equal(2),
				"the second pass sent more than its one Forward Open, so this spec proved nothing")

			// pass three: the unconnected transport is attempted. The
			// session alone proves nothing — connecting unconnected is TCP
			// plus RegisterSession and succeeds against almost anything —
			// so the walk's own device-properties queries go over
			// unconnected reads before the pass may return success
			Expect(input.Connect(ctx)).To(Succeed(),
				"the walk did not reach the unconnected transport on the third pass")
			c := newestConn(srv, 3)
			Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeZero(),
				"the descent sent a Forward Open over the unconnected transport")
			Expect(c.UnconnectedReads()).To(Equal(5),
				"the unconnected transport was accepted on its socket, not on the identity reads over it")

			// the first read over the new transport delivers, and the
			// landing says the one thing the walk owes the operator
			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1))
			value, err := batch[0].AsBytes()
			Expect(err).NotTo(HaveOccurred())
			Expect(string(value)).To(Equal("42"))

			messages := landings(logs)
			Expect(messages).To(HaveLen(1),
				"the descent was silent, or the walk spoke about it more than once")
			Expect(messages[0]).To(ContainSubstring("0x031C"),
				"the landing does not name the controller's status")
			Expect(messages[0]).To(ContainSubstring("unconnected messaging"),
				"the landing does not name the transport taken")
			Expect(messages[0]).To(ContainSubstring("at most 498 bytes of data per tag (504 bytes including its headers)"),
				"the landing does not name the new ceiling")
			Expect(messages[0]).To(ContainSubstring("dint"),
				"the landing does not name the affected tags")
			Expect(messages[0]).To(ContainSubstring("Whoever administers the controller"),
				"the landing does not say who has to act")

			// exactly two Forward Opens for the whole walk: one per refused
			// pass, and none from the transport below
			Expect(forwardOpens(srv.Conns())).To(Equal(2))

			Expect(input.Close(ctx)).To(Succeed())
		})

	// A route-path refusal is 0x0311, 0x0312, 0x0315 or 0x0318 under general
	// status 0x01. An unconnected read is routed over the same route, so
	// switching cannot fix what any of them names (routePathRefusal in
	// pacing.go explains the caveat for 0x0315), and one error naming the
	// slot would become N per-tag errors that do not. The retry loop keeps
	// asking over the CIP connection, once a minute; a pollRate of 0 drops
	// that wait so the spec sees several attempts.
	DescribeTable("never descends for a route-path reason on the first connect, because an unconnected read is routed over the same route",
		func(ctx SpecContext, code uint16) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			srv.RefuseForwardOpen(0x01, 0, code)
			input := walkInputAt(srv, oneDintTagYAML, nil)
			input.PollRate = 0

			for range 3 {
				err := input.Connect(ctx)
				Expect(err).To(MatchError(ContainSubstring("rejects the connection path")),
					"a route-path refusal did not point at the path")
				Expect(err.Error()).NotTo(ContainSubstring("messagingMode: unconnected"),
					"a route-path refusal pointed at the mode that sends the same path")
			}
			Expect(srv.Conns()).To(HaveLen(3),
				"the retry loop stopped asking over the CIP connection")
			Expect(forwardOpens(srv.Conns())).To(Equal(3),
				"an attempt after a route-path refusal sent no Forward Open")
			Expect(unconnectedAttempts(srv.Conns())).To(BeZero(),
				"a route-path refusal descended, so one error naming the slot would become N per-tag errors that do not")

			Expect(input.Close(ctx)).To(Succeed())
		},
		Entry("0x0311, port not available", uint16(0x0311)),
		Entry("0x0312, link address not valid", uint16(0x0312)),
		Entry("0x0315, invalid segment in connection path", uint16(0x0315)),
		Entry("0x0318, link address to self invalid", uint16(0x0318)),
	)

	// Every other refusal is worth one descent. 0x032D through 0x0332 are
	// not route-path refusals: they are CIP Security session errors, not
	// Connection Manager extended status, and no capture we hold shows a
	// controller returning one as a Forward Open extended status. A code
	// wrongly left off the route-path list costs one wasted descent; a code
	// wrongly on it keeps the walk off unconnected messaging at a controller
	// where that works, which is the exact failure this stack exists to
	// remove.
	DescribeTable("descends from the second refused pass for every refusal that is not a route-path refusal",
		func(ctx SpecContext, arm func(*faulteip.Server) *faulteip.Fault) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			arm(srv)
			input := walkInputAt(srv, oneDintTagYAML, nil)

			Expect(input.Connect(ctx)).To(HaveOccurred())
			Expect(input.Connect(ctx)).To(HaveOccurred())
			Expect(input.Connect(ctx)).To(Succeed(),
				"the walk did not reach the unconnected transport on the third pass")
			conns := srv.Conns()
			Expect(conns).To(HaveLen(3),
				"the descent did not start from nothing: a second TCP connection and a second RegisterSession per retry cycle")
			last := conns[len(conns)-1]
			Expect(last.LargeForwardOpens()+last.ForwardOpens()).To(BeZero(),
				"the transport below the CIP connection sent a Forward Open")
			Expect(last.UnconnectedReads()).To(Equal(5),
				"the unconnected transport was accepted on its socket, not on the identity reads over it")

			Expect(input.Close(ctx)).To(Succeed())
		},
		Entry("0x0113, out of connections — the refusal the transport below genuinely fixes",
			func(s *faulteip.Server) *faulteip.Fault { return s.RefuseForwardOpen(0x01, 0, 0x0113) }),
		Entry("0x0100, miscellaneous",
			func(s *faulteip.Server) *faulteip.Fault { return s.RefuseForwardOpen(0x01, 0, 0x0100) }),
		Entry("0x031C, the customer's own miscellaneous refusal",
			func(s *faulteip.Server) *faulteip.Fault { return s.RefuseForwardOpen(0x01, 0, 0x031C) }),
		Entry("0x032D, a CIP Security session error as extended status",
			func(s *faulteip.Server) *faulteip.Fault { return s.RefuseForwardOpen(0x01, 0, 0x032D) }),
	)

	// The wait a refused pass commits paces Forward Opens, and the pass
	// after a descent sends none, so the descent does not make the input
	// wait before it reads. The refusal run is kept across landings, so the
	// committed wait grows toward a minute, and waiting it on each landing
	// would cost that much data per refused climb.
	It("reads over the new transport without waiting the pause that paces Forward Opens",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			srv.RefuseForwardOpen(0x01, 0, 0x031C)
			input := walkInputAt(srv, oneDintTagYAML, nil)
			// the second pass commits a wait of four pollRates: 800 ms
			input.PollRate = 200 * time.Millisecond

			for range 2 {
				Expect(input.Connect(ctx)).To(HaveOccurred())
			}
			start := time.Now()
			Expect(input.Connect(ctx)).To(Succeed())
			Expect(time.Since(start)).To(BeNumerically("<", input.PollRate),
				"the descent waited the pause that paces Forward Opens before connecting without one")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// A config of hundreds of tags must not make the landing one unreadable
	// line: it names the first ten and counts the rest.
	It("names at most ten tags in the landing message", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		putIdentityAttributes(srv)
		var yaml strings.Builder
		yaml.WriteString("tags:\n")
		for i := 1; i <= 12; i++ {
			name := fmt.Sprintf("tag%02d", i)
			srv.PutTag(unconnectedTagPath(name), 0xC4, binary.LittleEndian.AppendUint32(nil, uint32(i)))
			fmt.Fprintf(&yaml, "  - name: %s\n    type: int32\n", name)
		}
		srv.RefuseForwardOpen(0x01, 0, 0x031C)
		logs := &logRecords{}
		input := walkInputAt(srv, yaml.String(), logs)

		for range 2 {
			Expect(input.Connect(ctx)).To(HaveOccurred())
		}
		Expect(input.Connect(ctx)).To(Succeed())
		batch, _, err := input.ReadBatch(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(12))

		messages := landings(logs)
		Expect(messages).To(HaveLen(1))
		Expect(messages[0]).To(ContainSubstring("tag01, tag02"))
		Expect(messages[0]).To(ContainSubstring("tag10 and 2 more"),
			"the landing listed more than ten tags, or did not count the rest")
		Expect(messages[0]).NotTo(ContainSubstring("tag11"))

		Expect(input.Close(ctx)).To(Succeed())
	})

	// General status 0x08 is "service not supported", and a device that
	// serves UCMM and implements no Forward Open at all answers it to both
	// size variants: the unconnected transport is the only mode it has.
	// Treating 0x08 like the size refusal it is paired with inside the
	// connected transport would refuse to try the one thing that works, at
	// exactly the class of device this walk exists for.
	It("descends for general status 0x08, service not supported", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		serveDint(srv)
		refuse := srv.RefuseForwardOpen(0x08, 0)
		input := walkInputAt(srv, oneDintTagYAML, nil)

		Expect(input.Connect(ctx)).To(HaveOccurred(),
			"a device with no Forward Open was connected with")
		// the fall to the standard size is the connected transport's own
		// (it demotes on 0x08), so the first pass tried both variants and
		// the demoted second pass tried the standard one
		Expect(input.Connect(ctx)).To(HaveOccurred())
		Expect(refuse.Count()).To(Equal(3),
			"the passes did not try both size variants inside the connect, so this spec proved nothing")

		Expect(input.Connect(ctx)).To(Succeed(),
			"a device whose only mode is unconnected was left without one")
		conns := srv.Conns()
		last := conns[len(conns)-1]
		Expect(last.LargeForwardOpens()+last.ForwardOpens()).To(BeZero(),
			"the walk sent a Forward Open to a device that answers 0x08 to both variants")
		Expect(last.UnconnectedReads()).To(Equal(5))

		Expect(input.Close(ctx)).To(Succeed())
	})

	// A connection-size refusal, 0x0109, never descends; the retry loop
	// keeps asking: the fall from the Large to the standard size happens
	// inside one connect of the connected transport, so the pass has
	// already tried the standard size, and the controller refused that too
	// — every controller that reaches this branch did. Its maximum
	// connection size is below the standard Forward Open's 511 bytes, the
	// smallest the input asks for, and the refusal carries that maximum as
	// its parameter word (ODVA Vol. 1, the Connection Manager's error
	// codes), so the error names both. The unconnected reply budget is not
	// a connection size and not bound by the connection-size limit, so the
	// error must not pit the two against each other: whether reading
	// without a connection works at such a controller is not something a
	// size refusal says.
	It("does not descend on a connection-size refusal, and its reason names the limit that was refused",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			// 0x0109's parameter word is the controller's maximum connection
			// size: 480 bytes, below the standard connection's 511, so the
			// controller refuses both sizes the input asks for
			srv.RefuseForwardOpen(0x01, 0, 0x0109, 480)
			input := walkInputAt(srv, oneDintTagYAML, nil)

			for pass := 1; pass <= 4; pass++ {
				err := input.Connect(ctx)
				Expect(err).To(MatchError(ContainSubstring(
					"connection size is the problem")),
					"pass %d: the walk did not say why it will not descend on a size refusal", pass)
				Expect(err).To(MatchError(ContainSubstring("511")),
					"pass %d: the reason did not name the smallest connection size the input asks for", pass)
				Expect(err).To(MatchError(ContainSubstring("480")),
					"pass %d: the refusal carries the controller's maximum connection size as its parameter word, and the error did not name it", pass)
				Expect(err.Error()).NotTo(ContainSubstring("messagingMode: unconnected"),
					"pass %d: whether the field helps at such a controller is not something a size refusal says, so the error must not send the operator there", pass)
				Expect(err.Error()).NotTo(ContainSubstring("smaller limit"),
					"pass %d: the unconnected reply budget is not a connection size, so the reason conflated two limits that are not bound together", pass)
			}

			conns := srv.Conns()
			Expect(conns).To(HaveLen(4),
				"a pass attempted no transport of its own, so this spec proved nothing")
			for i, c := range conns {
				Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeNumerically(">=", 1),
					"pass %d did not attempt the connected transport", i+1)
				Expect(c.UnconnectedReads()).To(BeZero(),
					"pass %d descended on a connection-size refusal", i+1)
			}

			Expect(input.Close(ctx)).To(Succeed())
		})

	// 0x0109 means invalid connection size only under general status 0x01,
	// the rule routePathRefusal states (pacing.go); under any other general
	// status the additional words mean something else, so a Forward Open
	// answered with 0x0F is not a connection-size refusal however its first
	// additional word reads, and the walk descends on it like on any other
	// refusal the unconnected transport may get past.
	It("descends on a 0x0109 word under a general status that is not 0x01",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			srv.RefuseForwardOpen(0x0F, 0, 0x0109)
			input := walkInputAt(srv, oneDintTagYAML, nil)

			for pass := 1; pass <= 2; pass++ {
				err := input.Connect(ctx)
				Expect(err).To(HaveOccurred(),
					"pass %d: a controller that refuses every Forward Open was connected with", pass)
				Expect(err.Error()).NotTo(ContainSubstring("connection size is the problem"),
					"pass %d: a 0x0109 word under general status 0x0F was read as a connection-size refusal", pass)
			}

			Expect(input.Connect(ctx)).To(Succeed(),
				"a controller whose refusals the unconnected transport may get past was left without a mode")
			c := newestConn(srv, 3)
			Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeZero(),
				"the landing transport sent a Forward Open")
			Expect(c.UnconnectedReads()).To(Equal(5),
				"the landing transport did not read over Unconnected Send")

			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1), "the session read nothing, so this spec proved nothing")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// The size check runs again before the unconnected transport is
	// accepted, and an item that is too big refuses the descent: the bridge
	// stays on the connected transport and the error names the remedy,
	// because at a controller that refuses every Forward Open that refusal
	// means no data at all — an outage with a better error, whose error has
	// to carry the way out. For a tag the check knows is over the ceiling
	// the way out is taking it out of the list: the pinned mode's own
	// startup check (size.go) refuses such a tag with an error that says to
	// read it over a CIP connection instead — the mode the operator just
	// left, because the controller refuses one — so naming the field here
	// sends the operator round a loop of two errors, and taking the tag out
	// of the list is the only change that reads the rest.
	It("refuses the descent when a tag cannot fit an unconnected reply, and names the remedy that works",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			srv.RefuseForwardOpen(0x01, 0, 0x031C)
			input := walkInputAt(srv, `
tags:
  - name: RecipeBuffer
    type: arrayofint32
    length: 200
  - name: dint
    type: int32
`, nil)

			Expect(input.Connect(ctx)).To(HaveOccurred())
			err := input.Connect(ctx)
			Expect(err).To(MatchError(ContainSubstring("RecipeBuffer")),
				"the gate refused the descent without naming the tag that will not fit")
			Expect(err).To(MatchError(ContainSubstring("out of the list")),
				"the gate refused the descent without naming the remedy that works for a tag over the ceiling")
			Expect(err).To(MatchError(ContainSubstring("at most 498 bytes of data per tag (504 bytes including its headers)")),
				"the gate refused the descent without naming the ceiling it refused for")
			Expect(err).To(MatchError(HaveSuffix(
				`. The input stays on the CIP connection and keeps retrying instead of switching to unconnected messaging. `+
					`An unconnected read returns at most 498 bytes of data per tag (504 bytes including its headers), too few for "RecipeBuffer" (800 bytes): `+
					`take it out of the list to let the input switch.`)),
				"the gate's error is not the sentence an operator reads")
			Expect(err.Error()).NotTo(ContainSubstring("messagingMode: unconnected"),
				"the field is refused at startup for a tag over the ceiling, so naming it here sends the operator to the error that sends them back")

			// the bridge stays on the connected transport, attempting a
			// doomed Forward Open every pass — the gate's refusal is an
			// outage with a better error, and the error named the way out
			Expect(input.Connect(ctx)).To(MatchError(
				ContainSubstring("the controller refused to open a CIP connection")))
			Expect(unconnectedAttempts(srv.Conns())).To(BeZero(),
				"the gate let the walk descend with a tag that cannot fit")
			Expect(forwardOpens(srv.Conns())).To(Equal(3),
				"the gate-refused passes did not attempt the connected transport")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// "Unsizeable" is not "fits": the check is blind to user-defined types
	// and Add-On Instructions, which is the category most likely to be
	// large. A configuration of small tags plus one such type must not
	// pass the gate, descend, and then fail the big read per poll through
	// the skip path, which is a log line — a green bridge quietly missing
	// its large tags is the defect somebody debugs two years later without
	// ever suspecting the transport changed underneath them.
	It("refuses the descent when the gate cannot size a tag, because unsizeable is not fits",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			srv.RefuseForwardOpen(0x01, 0, 0x031C)
			input := walkInputAt(srv, `
tags:
  - name: SolenoidValveUDT
    type: struct
  - name: dint
    type: int32
`, nil)

			Expect(input.Connect(ctx)).To(HaveOccurred())
			err := input.Connect(ctx)
			Expect(err).To(MatchError(ContainSubstring("SolenoidValveUDT")),
				"an unsizeable tag passed the gate as if it fitted")
			Expect(err).To(MatchError(ContainSubstring("messagingMode: unconnected")),
				"the gate refused the descent without naming the way out")
			Expect(err).To(MatchError(HaveSuffix(
				`. The input stays on the CIP connection and keeps retrying instead of switching to unconnected messaging. `+
					`The input cannot check the size of "SolenoidValveUDT", which only the controller knows: `+
					`set messagingMode: unconnected to read the other tags without a connection and log it by name if it does not fit.`)),
				"the gate's error is not the sentence an operator reads")

			Expect(input.Connect(ctx)).To(HaveOccurred())
			Expect(unconnectedAttempts(srv.Conns())).To(BeZero(),
				"the gate let the walk descend with a tag it cannot size")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// A configuration can carry both verdicts at once — one tag over the
	// ceiling, one the check cannot size — and each still names the remedy
	// that works for it: the over-ceiling tag has to leave the list, and
	// the unsized one may stay, because the pinned mode's startup check
	// lets it start and fails its reads by name.
	It("refuses the descent naming the remedy that works for each verdict, when a config carries both",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			srv.RefuseForwardOpen(0x01, 0, 0x031C)
			input := walkInputAt(srv, `
tags:
  - name: RecipeBuffer
    type: arrayofint32
    length: 200
  - name: SolenoidValveUDT
    type: struct
  - name: dint
    type: int32
`, nil)

			Expect(input.Connect(ctx)).To(HaveOccurred())
			err := input.Connect(ctx)
			Expect(err).To(MatchError(ContainSubstring("RecipeBuffer")),
				"the gate did not name the tag that cannot fit")
			Expect(err).To(MatchError(ContainSubstring("SolenoidValveUDT")),
				"the gate did not name the tag it cannot size")
			Expect(err).To(MatchError(ContainSubstring("out of the list")),
				"the over-ceiling verdict lost the remedy that works for it")
			Expect(err).To(MatchError(ContainSubstring("messagingMode: unconnected")),
				"the unsized verdict lost the remedy that works for it, which the pinned mode's startup check lets through")
			Expect(err).To(MatchError(HaveSuffix(
				`too few for "RecipeBuffer" (800 bytes): take it out of the list. `+
					`The input cannot check the size of "SolenoidValveUDT", which only the controller knows: `+
					`once those are out of the list, set messagingMode: unconnected to read the other tags without a connection and log it by name if it does not fit.`)),
				"with both kinds of tag, the remedies must not contradict each other: pinned unconnected refuses the over-ceiling tag at startup")
			Expect(unconnectedAttempts(srv.Conns())).To(BeZero(),
				"the gate let the walk descend with a tag that cannot fit and one it cannot size")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// The climb back fires after three polls that deliver on the unconnected
	// transport, so a controller that stopped refusing gets its CIP
	// connection back, at the 4000-byte connection size gologix requests by
	// default in a Large Forward Open.
	It("climbs back to the CIP connection after three polls that deliver", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		serveDint(srv)
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x031C)
		logs := &logRecords{}
		input := walkInputAt(srv, oneDintTagYAML, logs)

		// descend and land
		for range 2 {
			Expect(input.Connect(ctx)).To(HaveOccurred())
		}
		Expect(input.Connect(ctx)).To(Succeed())
		batch, _, err := input.ReadBatch(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1), "the session read nothing, so this spec proved nothing")
		Expect(landings(logs)).To(HaveLen(1))

		// two more delivering polls complete the three the climb counts, and
		// the next read asks the pipeline to reconnect
		for range 2 {
			batch, _, err = input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1))
		}
		_, _, err = input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected),
			"the walk stayed on the unconnected transport forever, so a recovered controller never got its connection back")

		// the climb offers the CIP connection again, and the controller
		// that stopped refusing grants it
		refuse.Disarm()
		Expect(input.Connect(ctx)).To(Succeed(),
			"the climb did not re-offer the CIP connection")
		c := newestConn(srv, 4)
		Expect(c.LargeForwardOpens()).To(Equal(1),
			"the climb did not ask for the CIP connection, or asked at the standard size")
		Expect(c.UnconnectedReads()).To(BeZero(),
			"the climb connected the unconnected transport again")

		// faulteip serves no connected read, so the poll fails per tag and
		// the input asks to reconnect — and stays on the CIP connection
		// the controller keeps granting: the walk re-descends only on
		// refused Forward Opens, never on read failures
		_, _, err = input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected))
		Expect(input.Connect(ctx)).To(Succeed())
		c = newestConn(srv, 5)
		Expect(c.LargeForwardOpens()).To(Equal(1),
			"a failed read walked the input off the CIP connection the controller grants again")
		Expect(c.UnconnectedReads()).To(BeZero())
		Expect(landings(logs)).To(HaveLen(1),
			"a climb that was answered said something about transports")

		Expect(input.Close(ctx)).To(Succeed())
	})

	// A controller that still refuses costs a climb one Forward Open: the
	// run of refused passes survives the landing, so the refused climb is
	// the run's third refusal and descends at once, where the first descent
	// waited for a second refusal. The re-landing is the same run, so its
	// message is logged at debug level: the warning was already said.
	It("re-lands after the single Forward Open of a refused climb, and warns only once",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			srv.RefuseForwardOpen(0x01, 0, 0x031C)
			logs := &logRecords{}
			input := walkInputAt(srv, oneDintTagYAML, logs)

			// descend and land, then read three polls that deliver
			for range 2 {
				Expect(input.Connect(ctx)).To(HaveOccurred())
			}
			Expect(input.Connect(ctx)).To(Succeed())
			for range 3 {
				batch, _, err := input.ReadBatch(ctx)
				Expect(err).NotTo(HaveOccurred())
				Expect(batch).To(HaveLen(1))
			}
			_, _, err := input.ReadBatch(ctx)
			Expect(err).To(MatchError(service.ErrNotConnected),
				"the climb never asked the pipeline to reconnect")

			// the climb: one refused pass, a descent, and a re-landing
			Expect(input.Connect(ctx)).To(MatchError(
				ContainSubstring("the controller refused to open a CIP connection")))
			Expect(forwardOpens(srv.Conns())).To(Equal(3),
				"the refused climb sent more than its one Forward Open")
			Expect(input.Connect(ctx)).To(Succeed(),
				"the refused climb did not descend on its single Forward Open")
			c := newestConn(srv, 5)
			Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeZero(),
				"the re-landing sent a Forward Open")

			// the re-landing's acceptance is the read of the next poll: the
			// device-properties queries run once per input, so this transport
			// has no probe read of its own left
			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1))
			Expect(c.UnconnectedReads()).To(Equal(1),
				"the re-landing was accepted without a read proving the transport")
			Expect(landings(logs)).To(HaveLen(1),
				"the re-landing warned again, so the warning becomes noise at a controller that keeps refusing")
			Expect(allLandings(logs)).To(HaveLen(2),
				"the re-landing was not logged at all, or more than once")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// A route-path refusal and the size refusal never descend on the first
	// connect, because nothing has shown that the route works. A climb from
	// unconnected reads that delivered has shown it: those reads were
	// routed over the same route. So a climb refused for a route-path code,
	// or for 0x0109 at both connection sizes, switches back to unconnected
	// messaging like any other refused climb, instead of stopping the reads
	// that worked or staying on a connection the controller will not open.
	DescribeTable("returns to unconnected messaging when a climb from delivering reads is refused for a route-path or size reason",
		func(ctx SpecContext, code uint16) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			first := srv.RefuseForwardOpen(0x01, 0, 0x031C)
			input := walkInputAt(srv, oneDintTagYAML, nil)

			// descend and land, then read three polls that deliver
			for range 2 {
				Expect(input.Connect(ctx)).To(HaveOccurred())
			}
			Expect(input.Connect(ctx)).To(Succeed())
			for range 3 {
				batch, _, err := input.ReadBatch(ctx)
				Expect(err).NotTo(HaveOccurred())
				Expect(batch).To(HaveLen(1))
			}
			_, _, err := input.ReadBatch(ctx)
			Expect(err).To(MatchError(service.ErrNotConnected),
				"the climb never asked the pipeline to reconnect")

			// the climb's Forward Open is refused for a reason the first
			// connect never descends on
			first.Disarm()
			refuse := srv.RefuseForwardOpen(0x01, 0, code)
			err = input.Connect(ctx)
			Expect(err).To(MatchError(ContainSubstring("the controller refused to open a CIP connection")))
			Expect(refuse.Fired()).To(BeTrue(), "the climb's refusal never fired, so this spec proved nothing")
			Expect(err).NotTo(MatchError(ContainSubstring("rejects the connection path")),
				"a refused climb from delivering reads was retried over the CIP connection instead of the reads that worked")

			Expect(input.Connect(ctx)).To(Succeed(),
				"the refused climb did not return to unconnected messaging")
			c := newestConn(srv, 5)
			Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeZero(),
				"the return to unconnected messaging sent a Forward Open")
			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1))

			Expect(input.Close(ctx)).To(Succeed())
		},
		Entry("0x0311, port not available", uint16(0x0311)),
		Entry("0x0312, link address not valid", uint16(0x0312)),
		Entry("0x0315, invalid segment in connection path", uint16(0x0315)),
		Entry("0x0318, link address to self invalid", uint16(0x0318)),
		Entry("0x0109, invalid connection size, at both sizes", uint16(0x0109)),
	)

	// The cost of a controller that never grants a connection again: each
	// refused climb doubles the polls before the next one, up to about a
	// minute of polls, so the Forward Opens grow with the logarithm of the
	// polls until the ceiling and then once per ceiling, never once every
	// few polls. The spec caps the ceiling at 24 polls so twenty climbs stay
	// quick at a pollRate of zero.
	It("doubles the polls between climbs a controller keeps refusing, up to the ceiling, and warns once",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			srv.RefuseForwardOpen(0x01, 0, 0x031C)
			logs := &logRecords{}
			input := walkInputAt(srv, oneDintTagYAML, logs)
			input.SetClimbCeiling(24 * time.Millisecond)

			const climbs = 22
			var between []int
			polls, values := 0, 0
			opens := 0
			for range 5000 {
				if len(between) == climbs {
					break
				}
				if input.CIP == nil || !input.CIP.Connected() {
					_ = input.Connect(ctx)
					if now := forwardOpens(srv.Conns()); now != opens {
						if opens >= 2 {
							between = append(between, polls)
						}
						opens = now
						polls = 0
					}

					continue
				}
				batch, _, err := input.ReadBatch(ctx)
				if err == nil {
					polls++
					values += len(batch)
				}
			}

			Expect(between).To(HaveLen(climbs), "the walk stopped climbing, so this spec proved nothing")
			want := []int{3, 6, 12, 24}
			for len(want) < climbs {
				want = append(want, 24)
			}
			Expect(between).To(Equal(want),
				"the polls between two refused climbs did not double up to the ceiling")
			Expect(forwardOpens(srv.Conns())).To(Equal(2+climbs),
				"a refused climb sent more than its one Forward Open")
			Expect(values).To(BeNumerically(">=", 3+6+12+24*(climbs-4)),
				"polls between climbs were lost")
			Expect(landings(logs)).To(HaveLen(1),
				"a controller that keeps refusing got a warning per climb")
			// one landing per descent but the last, whose poll the loop
			// stopped before
			Expect(allLandings(logs)).To(HaveLen(climbs))
			// the descent's own record follows the landing messages: said
			// once at info for the run of refusals, and at debug on every
			// refused climb after it
			Expect(descentRecords(logs, slog.LevelInfo)).To(HaveLen(1),
				"the switch was said at info level more than once in one run of refusals")
			Expect(descentRecords(logs, slog.LevelDebug)).To(HaveLen(climbs + 1))

			Expect(input.Close(ctx)).To(Succeed())
		})

	// A granted Forward Open ends the run of refusals: a later refusal run
	// starts from scratch, with the first refusal not descending, the first
	// interval of three polls, and a warning on landing.
	It("starts over when a climb's Forward Open is granted", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		serveDint(srv)
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x031C)
		logs := &logRecords{}
		input := walkInputAt(srv, oneDintTagYAML, logs)

		// descend, land, and climb once into a refusal, so the run has grown
		// its interval to six polls and has said its warning
		for range 2 {
			Expect(input.Connect(ctx)).To(HaveOccurred())
		}
		Expect(input.Connect(ctx)).To(Succeed())
		for range 3 {
			_, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
		}
		_, _, err := input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected))
		Expect(input.Connect(ctx)).To(HaveOccurred())
		Expect(input.Connect(ctx)).To(Succeed())
		for range 6 {
			_, _, err = input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred(),
				"the interval after a refused climb did not grow to six polls")
		}
		Expect(landings(logs)).To(HaveLen(1))

		// the controller grants the next climb
		refuse.Disarm()
		_, _, err = input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected))
		Expect(input.Connect(ctx)).To(Succeed(), "the granted climb did not connect")
		opens := forwardOpens(srv.Conns())

		// and refuses again later: faulteip serves no connected read, so the
		// poll asks for a reconnect, which meets the new refusal
		srv.RefuseForwardOpen(0x01, 0, 0x031C)
		_, _, err = input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected))
		Expect(input.Connect(ctx)).To(HaveOccurred())
		Expect(input.Connect(ctx)).To(HaveOccurred(),
			"the first refusal after a granted Forward Open descended: the granted connect did not end the run")
		Expect(forwardOpens(srv.Conns())).To(Equal(opens + 2))
		Expect(input.Connect(ctx)).To(Succeed())

		// the new run warns on landing, and climbs after three polls again
		for range 3 {
			_, _, err = input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(landings(logs)).To(HaveLen(2),
			"the landing of a new run of refusals was not a warning")
		// the switch of a new run is said at info again, as its landing is
		// warned again: without the reset the second descent would be
		// logged at debug and the operator would see a transport change
		// with nothing at info to say so
		Expect(descentRecords(logs, slog.LevelInfo)).To(HaveLen(2),
			"the switch of a new run of refusals was not said at info level")
		_, _, err = input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected),
			"the new run kept the grown interval instead of starting at three polls")

		Expect(input.Close(ctx)).To(Succeed())
	})

	// The corner the walk's acceptance leaves: the reads that gate the
	// first landing are the connect's own identity queries, not reads of the
	// configured tags, so a controller can answer those and fail every
	// read of the tags. The walk lands, every poll fails, and no delivering poll
	// ever comes to climb on: without the empty-poll climb the input would
	// stick on the unconnected transport for the life of the process, the
	// landing's one message would never be said — saying it needs a read
	// that succeeds — and a controller that starts granting Forward Opens
	// would never be offered one again, where the behavior the walk
	// replaced kept probing and recovered on its own.
	It("says so and offers the CIP connection again when the transport it landed on delivers nothing",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			putIdentityAttributes(srv)
			dint := srv.PutTag(unconnectedTagPath("dint"), 0xC4,
				binary.LittleEndian.AppendUint32(nil, 42))
			refuse := srv.RefuseForwardOpen(0x01, 0, 0x031C)
			// the controller answers the identity reads and fails every read
			// of the configured tag, persistently
			srv.RefuseTagRead(dint, 0x04, 0x0312)
			logs := &logRecords{}
			input := walkInputAt(srv, oneDintTagYAML, logs)

			// two refused passes, then the descent: the identity reads answer,
			// so the unconnected transport is accepted although the tag cannot
			// be read over it
			for range 2 {
				Expect(input.Connect(ctx)).To(HaveOccurred())
			}
			Expect(input.Connect(ctx)).To(Succeed(),
				"the identity reads answer, so the descent must accept the transport")
			c := newestConn(srv, 3)
			Expect(c.UnconnectedReads()).To(Equal(5),
				"the reads that gated acceptance were not the connect's identity queries")

			// three polls deliver nothing: the controller answers every
			// read with a status, so each poll comes back empty and keeps its
			// session, and no delivering read ever comes to climb on
			for range 3 {
				batch, _, err := input.ReadBatch(ctx)
				Expect(err).NotTo(HaveOccurred(),
					"the controller answered every read, so the poll must not ask for a reconnect")
				Expect(batch).To(BeEmpty(),
					"a tag the controller refused by name was published")
			}
			Expect(forwardOpens(srv.Conns())).To(Equal(2),
				"a poll that delivered nothing sent a Forward Open of its own")

			// the third empty poll makes the climb due, and the next poll
			// gives up the session for it
			_, _, err := input.ReadBatch(ctx)
			Expect(err).To(MatchError(service.ErrNotConnected),
				"the climb never fell due, so the input stays on a transport that delivers nothing")

			// the walk said the one thing a landing owes: the input is on the
			// unconnected transport and that transport delivers nothing — a
			// stuck input must not be silent
			messages := landings(logs)
			Expect(messages).To(HaveLen(1),
				"the input was stuck on a transport that delivers nothing, and nothing said so")
			Expect(messages[0]).To(ContainSubstring("0x031C"),
				"the message does not name the controller's status")
			Expect(messages[0]).To(ContainSubstring("delivered nothing"),
				"the message does not say that the transport delivers nothing")

			// the controller starts granting Forward Opens: the walk, which
			// re-offers the CIP connection after three empty polls, recovers —
			// the behavior the walk replaced would have
			refuse.Disarm()
			Expect(input.Connect(ctx)).To(Succeed(),
				"the walk never offered the CIP connection again, so a recovered controller never got its connection back")
			c = newestConn(srv, 4)
			Expect(c.LargeForwardOpens()).To(Equal(1),
				"the climb did not ask for the CIP connection, or asked at the standard size")
			Expect(c.UnconnectedReads()).To(BeZero(),
				"the climb connected the unconnected transport again")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// The Node-RED at this site dropped once in a twenty-second window, so a
	// bridge living on the unconnected transport reconnects often, and a
	// drop is not a reason to climb. A tag the controller refuses by name is
	// not a reason to stay below the connection either: the controller
	// answered, and one misspelled tag must not pin the input there for
	// good. Each row is a run of polls after the landing; the probe after it
	// is one more poll, which either climbs or reads.
	DescribeTable("counts the polls toward the climb that the controller answered on a live session",
		func(ctx SpecContext, steps []pollStep, climbs bool) {
			srv := faulteip.New(GinkgoT())
			putIdentityAttributes(srv)
			other := srv.PutTag(unconnectedTagPath("other"), 0xC4, binary.LittleEndian.AppendUint32(nil, 7))
			dint := srv.PutTag(unconnectedTagPath("dint"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
			srv.RefuseForwardOpen(0x01, 0, 0x031C)
			input := walkInputAt(srv, twoDintTagsYAML, nil)

			for range 2 {
				Expect(input.Connect(ctx)).To(HaveOccurred())
			}
			Expect(input.Connect(ctx)).To(Succeed())
			opens := forwardOpens(srv.Conns())

			for i, step := range steps {
				if !input.CIP.Connected() {
					Expect(input.Connect(ctx)).To(Succeed(),
						"step %d: the reconnect left the unconnected transport", i+1)
				}
				switch step {
				case deliver:
					batch, _, err := input.ReadBatch(ctx)
					Expect(err).NotTo(HaveOccurred(), "step %d", i+1)
					Expect(batch).To(HaveLen(2), "step %d", i+1)
				case partial:
					// a CIP path error: the controller answered for the tag
					refusal := srv.RefuseTagRead(other, 0x04)
					batch, _, err := input.ReadBatch(ctx)
					refusal.Disarm()
					Expect(err).NotTo(HaveOccurred(), "step %d", i+1)
					Expect(batch).To(HaveLen(1), "step %d", i+1)
				case empty:
					refusals := []*faulteip.Fault{
						srv.RefuseTagRead(other, 0x04),
						srv.RefuseTagRead(dint, 0x04),
					}
					batch, _, err := input.ReadBatch(ctx)
					for _, r := range refusals {
						r.Disarm()
					}
					// the controller answered every read with a status, so
					// the session works and the poll comes back empty rather
					// than asking for a reconnect
					Expect(err).NotTo(HaveOccurred(), "step %d", i+1)
					Expect(batch).To(BeEmpty(), "step %d", i+1)
				case drop:
					// the session is gone, as a transport error leaves it
					Expect(input.CIP.Disconnect()).To(Succeed())
					_, _, err := input.ReadBatch(ctx)
					Expect(err).To(MatchError(service.ErrNotConnected), "step %d", i+1)
				}
				Expect(forwardOpens(srv.Conns())).To(Equal(opens),
					"step %d climbed before the run was complete", i+1)
			}

			// the probe: a reconnect, if the last step lost the session, and
			// one more poll
			if input.CIP.Connected() {
				_, _, _ = input.ReadBatch(ctx)
			}
			if input.CIP == nil || !input.CIP.Connected() {
				_ = input.Connect(ctx)
			}
			climbed := forwardOpens(srv.Conns()) > opens
			if climbs {
				Expect(climbed).To(BeTrue(),
					"the run did not make the climb due, so the input stays below the connection")
			} else {
				Expect(climbed).To(BeFalse(),
					"the run made the climb due, so a hiccup cost a doomed Forward Open")
			}

			Expect(input.Close(ctx)).To(Succeed())
		},
		Entry("three polls that deliver climb",
			[]pollStep{deliver, deliver, deliver}, true),
		Entry("a tag the controller refuses by name does not break the run",
			[]pollStep{deliver, deliver, partial}, true),
		Entry("a drop breaks the run of delivering polls",
			[]pollStep{deliver, deliver, drop, deliver, deliver}, false),
		Entry("a poll that delivers nothing breaks the run of delivering polls",
			[]pollStep{deliver, deliver, empty, deliver, deliver}, false),
		Entry("three drops in a row climb, because the transport delivers nothing",
			[]pollStep{drop, drop, drop}, true),
		Entry("a poll that delivers breaks the run of drops",
			[]pollStep{drop, deliver, drop, drop}, false),
	)

	// The scenario the pass counter exists for: an ordinary plant restart,
	// where the bridge and the PLC boot together. The failures such a
	// restart produces carry no CIP status, so they are not passes of the
	// walk — count them and a bridge at a customer where connected
	// messaging works perfectly walks itself onto the unconnected
	// transport during boot, before the controller has refused anything.
	// A dropped device-properties read can fail only the first connect of
	// an input — the query runs once — but one phantom pass is enough to
	// see: it would make the first refusal the walk's second, which
	// descends at once.
	type bootFailureRow struct {
		times int
		arm   func(*faulteip.Server) *faulteip.Fault
	}

	DescribeTable("failures that carry no CIP status are not passes of the walk",
		func(ctx SpecContext, row bootFailureRow) {
			srv := faulteip.New(GinkgoT())
			serveDint(srv)
			boot := row.arm(srv)
			input := walkInputAt(srv, oneDintTagYAML, nil)

			for range row.times {
				Expect(input.Connect(ctx)).To(HaveOccurred())
			}
			Expect(boot.Count()).To(Equal(row.times),
				"the boot failure did not answer every connect, so this spec proved nothing")
			boot.Disarm()

			// the controller comes up refusing: the first refusal is the
			// walk's first pass, so it does not descend
			refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
			Expect(input.Connect(ctx)).To(MatchError(
				ContainSubstring("the controller refused to open a CIP connection")))
			conns := srv.Conns()
			last := conns[len(conns)-1]
			Expect(last.LargeForwardOpens()+last.ForwardOpens()).To(BeNumerically(">=", 1),
				"the first refusal after the boot failures attempted no transport, so this spec proved nothing")
			Expect(last.UnconnectedReads()).To(BeZero(),
				"the boot failures counted as passes, so a single refusal descended the walk")
			Expect(refuse.Count()).To(Equal(1))

			// and the second refusal descends, as any refusal run does
			Expect(input.Connect(ctx)).To(HaveOccurred())
			Expect(input.Connect(ctx)).To(Succeed(),
				"the refusal run that followed the boot failures never reached the unconnected transport")
			conns = srv.Conns()
			last = conns[len(conns)-1]
			Expect(last.LargeForwardOpens()+last.ForwardOpens()).To(BeZero(),
				"the refusal run that followed the boot failures descended to a Forward Open")
			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1),
				"the landing after the boot failures delivered no read, so this spec proved nothing")
			Expect(refuse.Count()).To(Equal(2))

			Expect(input.Close(ctx)).To(Succeed())
		},
		Entry("a RegisterSession that never answers, the bridge and the PLC booting together",
			bootFailureRow{times: 3, arm: (*faulteip.Server).NeverAnswerRegisterSession}),
		Entry("a dropped device-properties read after a granted Forward Open",
			bootFailureRow{times: 1, arm: (*faulteip.Server).DropOnGetAttribute}),
	)

	// The plant cold start's own failure: the dial. There is no controller
	// to refuse anything while the PLC is still booting.
	It("does not count a failed dial", func(ctx SpecContext) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		addr := ln.Addr().(*net.TCPAddr)
		Expect(ln.Close()).To(Succeed())

		input, err := parseItemsWithMode("", oneDintTagYAML)
		Expect(err).NotTo(HaveOccurred())
		input.Controller.IpAddress = addr.IP.String()
		input.Controller.Port = uint(addr.Port)

		for range 6 {
			Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("cannot connect to controller")))
		}

		// the controller comes up and refuses: the walk builds its client
		// from the controller, so the spec points the input at the one
		// that came up, as a bridge that kept its config would be
		srv := faulteip.New(GinkgoT())
		serveDint(srv)
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
		input.Controller.IpAddress = srv.Host()
		input.Controller.Port = srv.Port()
		input.CIP = nil

		Expect(input.Connect(ctx)).To(MatchError(
			ContainSubstring("the controller refused to open a CIP connection")))
		c := newestConn(srv, 1)
		Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeNumerically(">=", 1),
			"the first refusal after the dial failures attempted no transport, so this spec proved nothing")
		Expect(c.UnconnectedReads()).To(BeZero(),
			"six dial failures counted as passes, so a single refusal descended the walk "+
				"before the controller had refused anything")
		Expect(refuse.Count()).To(Equal(1))

		Expect(input.Close(ctx)).To(Succeed())
	})

	// A set messagingMode pins a transport, and nothing a user wrote is
	// rewritten: a pinned connected configuration keeps failing with the
	// controller's own reason, pass after pass, and never walks.
	It("never walks a pinned transport", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		srv.RefuseForwardOpen(0x01, 0, 0x031C)
		input, err := parseItemsWithMode("connected", oneDintTagYAML)
		Expect(err).NotTo(HaveOccurred())
		input.Controller.IpAddress = srv.Host()
		input.Controller.Port = srv.Port()

		for pass := 1; pass <= 5; pass++ {
			Expect(input.Connect(ctx)).To(MatchError(
				ContainSubstring("the controller refused to open a CIP connection")),
				"pass %d: a pinned transport must fail with the controller's reason", pass)
		}
		conns := srv.Conns()
		Expect(conns).To(HaveLen(5),
			"a pinned pass attempted no transport of its own, so this spec proved nothing")
		for i, c := range conns {
			Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeNumerically(">=", 1),
				"pass %d attempted no Forward Open", i+1)
			Expect(c.UnconnectedReads()).To(BeZero(),
				"pass %d walked a pinned transport", i+1)
		}

		Expect(input.Close(ctx)).To(Succeed())
	})
})
