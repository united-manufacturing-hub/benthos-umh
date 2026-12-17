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
	"errors"
	"fmt"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/united-manufacturing-hub/benthos-umh/eip_plugin"
	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/unconnected"
)

// These specs pin RefusalStatusOf for both transports: gologix returns the
// connected transport's refusals as a *CIPError, and the unconnected package
// reports its own reply status.

// unconnectedClientAt returns a connected unconnected client for the faulteip
// server, so a read reaches the server's armed refusals.
func unconnectedClientAt(srv *faulteip.Server) *unconnected.Client {
	client := unconnected.NewClient(gologix.Controller{IpAddress: srv.Host(), Port: srv.Port()}, socketTimeout)
	Expect(client.Connect()).To(Succeed())
	DeferCleanup(func() { _ = client.Disconnect() })

	return client
}

var _ = Describe("RefusalStatusOf", func() {
	It("reads gologix's *CIPError through any number of %w wraps", func() {
		err := fmt.Errorf("connect: %w", fmt.Errorf("forward open: %w",
			&gologix.CIPError{Code: 0x01, Extended: []uint16{0x0109, 0x0FDE}}))

		got, ok := RefusalStatusOf(err)
		Expect(ok).To(BeTrue())
		Expect(got).To(Equal(RefusalStatus{General: 0x01, Additional: []uint16{0x0109, 0x0FDE}}))
	})

	DescribeTable("reports no status for an error that carries none",
		func(err error) {
			_, ok := RefusalStatusOf(err)
			Expect(ok).To(BeFalse())
		},
		Entry("a nil error", nil),
		// gologix's encapsulation-status branch, which the cleanup suite
		// pins verbatim and which is not a CIP status
		Entry("an encapsulation error", errors.New("forward open failed. status: 100")),
		Entry("a transport error", errors.New("problem reading header from socket: i/o timeout")),
	)
})

var _ = Describe("the connected transport's refusals", func() {
	// gologix sends a Large Forward Open and retries at the standard size on
	// the same socket only when the refusal is about the size, so a refusal
	// that is not fires once per connect.

	// The customer's controller (ENG-8463) answers every Forward Open with
	// 0x01 and the miscellaneous 0x031C, and trailing bytes where a routing
	// error's remaining path size would be.
	It("reach the operator's error and RefusalStatusOf with every word the controller sent", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		refuse := srv.RefuseForwardOpen(0x01, 3, 0x031C)
		input := inputAt(srv)

		err := input.Connect(ctx)
		Expect(err).To(HaveOccurred())
		Expect(refuse.Count()).To(Equal(1), "the refusal did not answer the Forward Open of the refused connect, so this spec proved nothing")

		status, ok := RefusalStatusOf(err)
		Expect(ok).To(BeTrue(), "the input's own wrap hid the status")
		Expect(status.General).To(Equal(byte(0x01)))
		Expect(status.Additional).To(Equal([]uint16{0x031C}))

		// the remaining path size is present for routing errors only, and
		// 0x031C is none
		Expect(status.RemainingPath.Present).To(BeFalse(),
			"a miscellaneous refusal's trailing bytes were read as a remaining path size")

		Expect(err.Error()).To(ContainSubstring("general status 0x01 (connection failure)"))
		Expect(err.Error()).To(ContainSubstring("additional status 0x031C"))
		Expect(ForwardOpenRefused(err)).To(BeTrue())

		Expect(input.Close(ctx)).To(Succeed())
	})

	// 0x0109 is a connection-size refusal, and its second word is the
	// controller's maximum connection size. A size refusal is retried at the
	// standard size in the same connect, so the refusal answers both Forward
	// Opens and the error carries the second one's words.
	It("keep every additional status word, in wire order", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x0109, 0x0FDE)
		input := inputAt(srv)

		err := input.Connect(ctx)
		Expect(err).To(HaveOccurred())
		Expect(refuse.Count()).To(Equal(2), "the size refusal did not answer both Forward Opens, so this spec proved nothing")

		status, ok := RefusalStatusOf(err)
		Expect(ok).To(BeTrue())
		Expect(status.Additional).To(Equal([]uint16{0x0109, 0x0FDE}))

		Expect(input.Close(ctx)).To(Succeed())
	})

	// 0x0311 is a routing error, so the reply carries a remaining path size.
	// It is not a size refusal, so the connect sends no standard-size retry.
	It("read the remaining path size of a routing error, and the operator's error names it", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		refuse := srv.RefuseForwardOpen(0x01, 2, 0x0311)
		input := inputAt(srv)

		err := input.Connect(ctx)
		Expect(err).To(HaveOccurred())
		Expect(refuse.Count()).To(Equal(1), "the refusal did not answer the Forward Open of the refused connect, so this spec proved nothing")

		status, ok := RefusalStatusOf(err)
		Expect(ok).To(BeTrue())
		Expect(status.RemainingPath).To(Equal(gologix.RemainingPath{Words: 2, Present: true}))
		Expect(err.Error()).To(ContainSubstring("remaining path size 2 words"))

		Expect(input.Close(ctx)).To(Succeed())
	})
})

var _ = Describe("ForwardOpenRefused", func() {
	// The status decides, not the text around it: the wrap is not gologix's
	// "bad status on response".
	It("reports a CIPError under a wrap that is not gologix's wording as a refusal", func() {
		err := fmt.Errorf("the controller refused the forward open: %w",
			&gologix.CIPError{Code: 0x01, Extended: []uint16{0x031C}})

		Expect(ForwardOpenRefused(err)).To(BeTrue())
	})
})

var _ = Describe("the unconnected transport's refusals", func() {
	It("are readable through RefusalStatusOf, words in wire order", func() {
		srv := faulteip.New(GinkgoT())
		tag := srv.PutTag(unconnectedTagPath("refused"), 0xC4, binary.LittleEndian.AppendUint32(nil, 0))
		refuse := srv.RefuseTagRead(tag, 0x04, 0x0311, 0x0312)
		client := unconnectedClientAt(srv)

		var v int32
		err := client.Read("refused", &v)
		Expect(err).To(HaveOccurred())
		Expect(refuse.Count()).To(Equal(1), "the refusal never fired, so this spec proved nothing")

		status, ok := RefusalStatusOf(err)
		Expect(ok).To(BeTrue(), "the unconnected transport's status is not readable")
		Expect(status.General).To(Equal(byte(0x04)))
		Expect(status.Additional).To(Equal([]uint16{0x0311, 0x0312}))

		// the refusal is the embedded Read Tag's reply, not the Unconnected
		// Send's own, so it carries no remaining path size
		Expect(status.RemainingPath.Present).To(BeFalse())
		Expect(v).To(BeZero(), "a refused read wrote a value")
	})

	// 0x0311 is a routing error, so the Unconnected Send's own reply carries
	// a remaining path size.
	It("read the remaining path size of a routing error", func() {
		srv := faulteip.New(GinkgoT())
		tag := srv.PutTag(unconnectedTagPath("unrouted"), 0xC4, binary.LittleEndian.AppendUint32(nil, 0))
		refuse := srv.RouteRefuseTagRead(tag, 0x01, 3, 0x0311)
		client := unconnectedClientAt(srv)

		var v int32
		err := client.Read("unrouted", &v)
		Expect(err).To(HaveOccurred())
		Expect(refuse.Count()).To(Equal(1), "the refusal never fired, so this spec proved nothing")

		status, ok := RefusalStatusOf(err)
		Expect(ok).To(BeTrue())
		Expect(status.General).To(Equal(byte(0x01)))
		Expect(status.Additional).To(Equal([]uint16{0x0311}))
		Expect(status.RemainingPath).To(Equal(gologix.RemainingPath{Words: 3, Present: true}))
		Expect(status.Data).To(BeEmpty(), "the remaining path size was kept as data")
	})

	// A reply with general status 0x06 carries the bytes that fit, for
	// diagnosis; they are never a value.
	It("report a partial transfer's data through RefusalStatusOf, and never as a value", func() {
		srv := faulteip.New(GinkgoT())
		// 12345 is 39 30 00 00 little-endian, so the two bytes that fit are 39 30
		partial := srv.PutTag(unconnectedTagPath("partial"), 0xC4, binary.LittleEndian.AppendUint32(nil, 12345))
		partialFault := srv.PartialTagRead(partial, 2)
		client := unconnectedClientAt(srv)

		arr := []int32{-1, -1}
		err := client.Read("partial", arr)
		Expect(err).To(HaveOccurred())
		Expect(partialFault.Count()).To(Equal(1), "the partial transfer never fired, so this spec proved nothing")
		Expect(arr).To(Equal([]int32{-1, -1}), "a partial transfer was handed over as a value")

		status, ok := RefusalStatusOf(err)
		Expect(ok).To(BeTrue())
		Expect(status.General).To(Equal(byte(0x06)))
		Expect(status.Data).To(Equal([]byte{0x39, 0x30}))
	})
})
