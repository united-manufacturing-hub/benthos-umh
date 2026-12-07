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

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	. "github.com/united-manufacturing-hub/benthos-umh/eip_plugin"
	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/unconnected"
)

// The unconnected transport is a CIPReader like gologix's connected client.
// These specs put it in the input's CIP field by hand, without
// messagingMode, so they pin the transport apart from the config: the
// input's connect, device-properties query, poll and cleanup all run over
// Unconnected Send, and the per-tag skip path logs the transport's refusals.

// the transport implements the input's `CIPReader` interface
var _ CIPReader = (*unconnected.Client)(nil)

// unconnectedTagPath is the requested path of a tag name: one ANSI
// Extended Symbol Segment.
func unconnectedTagPath(name string) []byte {
	p := []byte{0x91, byte(len(name))}
	p = append(p, name...)
	if len(p)%2 == 1 {
		p = append(p, 0)
	}

	return p
}

// putIdentityAttributes puts the attributes the input's device-properties
// query reads, so a connect over the unconnected transport gets through
// them: class 1 (the Identity object), instance 1, attributes 1, 2, 3, 6
// and 7.
func putIdentityAttributes(srv *faulteip.Server) {
	for _, attr := range []byte{1, 2, 3} {
		srv.PutTag([]byte{0x20, 0x01, 0x24, 0x01, 0x30, attr}, 0xC4,
			binary.LittleEndian.AppendUint16(nil, 0x9999))
	}
	srv.PutTag([]byte{0x20, 0x01, 0x24, 0x01, 0x30, 0x06}, 0xC4,
		binary.LittleEndian.AppendUint32(nil, 0xDEADBEEF))
	srv.PutTag([]byte{0x20, 0x01, 0x24, 0x01, 0x30, 0x07}, 0xC4,
		[]byte{0x03, 'U', 'M', 'H'})
}

// unconnectedInput returns an input whose CIP client is the unconnected
// transport, reading the tags of items against srv.
func unconnectedInput(srv *faulteip.Server, items []*CIPReadItem, logs *logRecords) *EIPInput {
	path, err := gologix.ParsePath("1,0")
	Expect(err).NotTo(HaveOccurred())

	input := &EIPInput{
		Controller: &gologix.Controller{IpAddress: srv.Host(), Port: srv.Port(), Path: path},
		PollRate:   0,
		Items:      items,
	}
	input.SetSocketTimeout(socketTimeout)
	if logs != nil {
		input.Log = service.NewLoggerFromSlog(slog.New(logs))
	}
	input.CIP = unconnected.NewClient(*input.Controller, socketTimeout)

	return input
}

var _ = Describe("ethernetip input over the unconnected transport", func() {
	// The whole input, end to end over Unconnected Send: the connect's
	// device-properties queries, a poll that publishes a good tag and skips
	// a refused one through the existing per-tag skip path, with the status
	// words visible in the log line, and the session surviving the refusal.
	// No Forward Open and no Forward Close ever leave the input on this
	// transport, and Close is the plain socket close.
	It("publishes values, skips a refused tag by name, and never opens a CIP connection",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			putIdentityAttributes(srv)
			srv.PutTag(unconnectedTagPath("good"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
			bad := srv.PutTag(unconnectedTagPath("bad"), 0xC4, binary.LittleEndian.AppendUint32(nil, 0))
			refuse := srv.RefuseTagRead(bad, 0x01, 0x0311)
			logs := &logRecords{}

			input := unconnectedInput(srv, []*CIPReadItem{
				{TagName: "good", CIPDatatype: gologix.CIPTypeDINT},
				{TagName: "bad", CIPDatatype: gologix.CIPTypeDINT},
			}, logs)

			Expect(input.Connect(ctx)).To(Succeed())
			c := newestConn(srv, 1)
			Expect(c.UnconnectedReads()).To(Equal(5),
				"the device-properties queries went over unconnected Get Attribute Single")
			Expect(logs.messages(slog.LevelInfo)).To(ContainElement(ContainSubstring("UMH")),
				"the device name was not read, so this spec proved nothing")

			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1), "the refused tag published a message")
			value, err := batch[0].AsBytes()
			Expect(err).NotTo(HaveOccurred())
			Expect(string(value)).To(Equal("42"))
			name, _ := batch[0].MetaGet("eip_tag_name")
			Expect(name).To(Equal("good"))

			// the refused tag was skipped by name, with its status words in
			// the line: the per-tag failure the skip path logs
			warns := logs.messages(slog.LevelWarn)
			Expect(warns).To(ContainElement(And(
				ContainSubstring("Skipping bad"),
				ContainSubstring("0x0311"),
			)), "the skip log does not name the tag and its status; got %v", warns)
			Expect(refuse.Count()).To(Equal(1), "the refusal never fired, so this spec proved nothing")

			// the session survived the refusal, and the second poll reads again
			Expect(input.CIP.Connected()).To(BeTrue())
			batch, _, err = input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1), "the second poll did not publish the good tag")
			value, err = batch[0].AsBytes()
			Expect(err).NotTo(HaveOccurred())
			Expect(string(value)).To(Equal("42"))
			name, _ = batch[0].MetaGet("eip_tag_name")
			Expect(name).To(Equal("good"))
			Expect(refuse.Count()).To(Equal(2), "the second poll did not read the refused tag again")

			// this transport never opens or closes a CIP connection
			Expect(c.LargeForwardOpens() + c.ForwardOpens()).To(BeZero())
			Expect(c.CIPConnections()).To(BeZero())

			Expect(input.Close(ctx)).To(Succeed())
			Expect(c.ForwardCloses()).To(BeZero(), "Close sent a Forward Close for a connection that never existed")
			Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed())
			expectClientSockets(srv, 0, "Close left a socket open")
		})

	// A tag whose reply body does not fit its configured type, here a UDT
	// configured as string, fails that tag alone: the session stays up, the
	// skip path logs the tag by name, and the healthy tag keeps publishing
	// poll after poll instead of the input reconnecting every poll.
	It("skips a tag whose reply does not fit its type and keeps the session",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			putIdentityAttributes(srv)
			srv.PutTag(unconnectedTagPath("good"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
			// a structure handle, then a DINT 42 a string read takes for its
			// length, and four bytes more
			srv.PutTag(unconnectedTagPath("udt"), 0x02A0,
				append([]byte{0x34, 0x12}, binary.LittleEndian.AppendUint64(nil, 42)...))
			logs := &logRecords{}

			input := unconnectedInput(srv, []*CIPReadItem{
				{TagName: "good", CIPDatatype: gologix.CIPTypeDINT},
				{TagName: "udt", CIPDatatype: gologix.CIPTypeSTRING},
			}, logs)
			Expect(input.Connect(ctx)).To(Succeed())

			for range 2 {
				batch, _, err := input.ReadBatch(ctx)
				Expect(err).NotTo(HaveOccurred(), "the misfit tag made the input reconnect")
				Expect(batch).To(HaveLen(1), "the healthy tag did not publish")
				name, _ := batch[0].MetaGet("eip_tag_name")
				Expect(name).To(Equal("good"))
			}
			Expect(input.CIP.Connected()).To(BeTrue(), "the misfit tag dropped the session")
			Expect(srv.Conns()).To(HaveLen(1), "the input opened a new session")
			Expect(logs.messages(slog.LevelWarn)).To(ContainElement(And(
				ContainSubstring("Skipping udt"),
				ContainSubstring("check the tag's type and length settings"),
			)), "the skip log does not name the tag and what to check")

			Expect(input.Close(ctx)).To(Succeed())
		})

	// A transport error drops the session — on this transport the client
	// closes its own socket when the stream fails — and ReadBatch asks
	// Benthos to reconnect instead of reading on, the same way it does over
	// the connected transport.
	It("reports ErrNotConnected when the target drops the session mid-read",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			putIdentityAttributes(srv)
			srv.PutTag(unconnectedTagPath("dint"), 0xC4, binary.LittleEndian.AppendUint32(nil, 1))

			input := unconnectedInput(srv, []*CIPReadItem{
				{TagName: "dint", CIPDatatype: gologix.CIPTypeDINT},
			}, nil)

			Expect(input.Connect(ctx)).To(Succeed())
			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1), "the session read nothing, so this spec proved nothing")

			// the target goes away: the next read loses its socket, the
			// client drops the session, and the input asks for a reconnect
			Expect(srv.Close()).To(Succeed())
			_, _, err = input.ReadBatch(ctx)
			Expect(err).To(MatchError(service.ErrNotConnected))
			Expect(input.CIP.Connected()).To(BeFalse(),
				"the transport kept a session on a socket the target closed")
		})

	// The same fault one item later: a poll that has already read one
	// value and then loses the transport discards that value with the
	// poll. It was read from the controller and never handed to the
	// pipeline, so it is data lost exactly like a skipped read is, and
	// the handbook's rule that every intentional drop is counted reaches
	// it: the drop counter must count it.
	It("counts the values a poll already read when the target drops the session mid-read",
		func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			putIdentityAttributes(srv)
			srv.PutTag(unconnectedTagPath("good"), 0xC4, binary.LittleEndian.AppendUint32(nil, 42))
			// class 33, instance 1, attribute 1: the path the attribute
			// item's Get Attribute Single asks for
			srv.PutTag([]byte{0x20, 0x21, 0x24, 0x01, 0x30, 0x01}, 0xC4,
				binary.LittleEndian.AppendUint32(nil, 7))

			// the tag is read before the attribute, so a fault on the
			// attribute's read interrupts the poll only after the tag's
			// value was read
			input := unconnectedInput(srv, []*CIPReadItem{
				{TagName: "good", CIPDatatype: gologix.CIPTypeDINT},
				{
					IsAttribute:   true,
					CIPClass:      33,
					CIPInstance:   1,
					CIPAttribute:  1,
					AttributeName: "33-1-1",
					ConverterFunc: func(*gologix.CIPItem) (any, error) { return 7, nil },
				},
			}, nil)
			drops := &dropCounter{}
			input.Drops = drops

			Expect(input.Connect(ctx)).To(Succeed())
			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(2), "the session read nothing, so this spec proved nothing")

			// the target drops the socket on the attribute's read; the tag
			// before it was read already
			drop := srv.DropOnGetAttribute()
			_, _, err = input.ReadBatch(ctx)
			Expect(err).To(MatchError(service.ErrNotConnected),
				"a dropped socket did not end the poll")
			Expect(input.CIP.Connected()).To(BeFalse(),
				"the transport kept a session on a socket the target closed")
			Expect(drop.Count()).To(Equal(1), "the drop never fired, so this spec proved nothing")

			// the value the poll read before the transport was lost was
			// discarded with the poll, and must be counted: it is data lost,
			// not data never read
			Expect(drops.n.Load()).To(Equal(int64(1)),
				"the input did not count the value the poll read and then discarded")
		})
})
