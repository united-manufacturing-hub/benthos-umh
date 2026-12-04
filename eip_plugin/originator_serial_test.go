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
	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// The input builds its gologix client as a struct literal, and before
// ENG-8528 that literal left the originator serial number zero: no other
// EtherNet/IP client sends a zero one, a controller can treat it as part of
// an invalid connection request, and gologix's own constructor draws a real
// one. The spec below pins the serial non-zero through the whole Forward
// Open the input sends, over a real socket, and pins with it everything a
// wrong route to a real serial would have changed silently: a client rebuilt
// through gologix's NewClient would carry a non-zero serial and, unseen, the
// constructor's own Controller with the default path 1,0 and port 44818
// (discarding the configured endpoint and path), AutoConnect on (the session
// leak ENG-8436 describes), and gologix's own logger instead of cipLogger.
var _ = Describe("the originator serial number the input presents", func() {
	It("is a real one in the Forward Open, and the request is otherwise what it was", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())

		// a path other than gologix's default 1,0, so the connection path
		// bytes distinguish the configured route from the constructor's
		path, err := gologix.ParsePath("1,1")
		Expect(err).NotTo(HaveOccurred(), "could not set the spec up: ParsePath rejected 1,1")
		controller := &gologix.Controller{IpAddress: srv.Host(), Port: srv.Port(), Path: path}

		input := inputFor(controller)
		Expect(input.Connect(ctx)).To(Succeed())
		firstConn := newestConn(srv, 1)

		// a second input in the same process, on the default path: the
		// serial is one per process, so both present the same one
		second := inputFor(controllerAt(srv.Host(), srv.Port()))
		Expect(second.Connect(ctx)).To(Succeed())
		secondConn := newestConn(srv, 2)
		for i, c := range []*faulteip.Conn{firstConn, secondConn} {
			Expect(c.LargeForwardOpens()).To(Equal(1),
				"connection %d carried %d Forward Opens, so this spec proved nothing", i+1, c.LargeForwardOpens())
			Expect(c.LastForwardOpenOriginatorSerial()).NotTo(BeZero(),
				"connection %d: the Forward Open presented originator serial number 0", i+1)
			// 0x9999 is the input's vendor id, gologix's default, spelled out
			// here so this spec pins it as the wire sees it
			Expect(c.LastForwardOpenVendorID()).To(Equal(uint16(0x9999)),
				"connection %d: the Forward Open presented another vendor id than the input's 0x9999", i+1)
			Expect(c.RegisterRequestHandle()).To(BeZero(),
				"connection %d: RegisterSession carried session handle %d", i+1, c.RegisterRequestHandle())
		}
		Expect(firstConn.LastForwardOpenOriginatorSerial()).To(Equal(secondConn.LastForwardOpenOriginatorSerial()),
			"two inputs in one process presented different originator serial numbers")

		// the connection path bytes are what gologix serializes for the
		// configured path and the Message Router, the same route the client
		// asked along before the serial was set
		want, err := gologix.Serialize(path, gologix.CipObject_MessageRouter, gologix.CIPInstance(1))
		Expect(err).NotTo(HaveOccurred(), "could not set the spec up: Serialize failed")
		Expect(firstConn.LastForwardOpenPath()).To(Equal(want.Bytes()),
			"the Forward Open asked along another route than the configured 1,1")

		Expect(input.Close(ctx)).To(Succeed())
		Expect(second.Close(ctx)).To(Succeed())
	})
})
