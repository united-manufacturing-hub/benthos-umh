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

package faultopcua_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/gopcua/opcua"
	"github.com/gopcua/opcua/ua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// Subscriptions are the OPC UA input's main mode, so the fixture has to
// deliver them whatever else it is doing. Two separate properties live here,
// and the same client proves both: the server announces a stored value to a
// subscriber, and it does so without consulting the node's hooks.
//
// The second is the behaviour change the hook model brought: under the arm
// methods a monitored item's read met an armed fault, and now it does not.
// [Server.ns] answers it directly. The internal suite pins that against
// Attribute itself; this pins it where a consumer would meet it, through a
// real subscription.
var _ = Describe("a node a client subscribes to", func() {
	It("announces a written value to the subscriber without asking the hooks", func() {
		srv, client, v := startServer("Setpoint", int32(7))
		id := nodeID(v)

		// A Read hook that would be impossible to miss if the monitored
		// read ever reached it: it counts first, then refuses. A
		// subscriber that met it would see BadInternalError rather than
		// a value, and hit would be above zero at the end.
		var hit atomic.Int64
		srv.Behave(v, faultopcua.Behavior{
			Read: func(_ *faultopcua.Conn) *ua.DataValue {
				hit.Add(1)
				return faultopcua.Status(ua.StatusBadInternalError)
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		notify := make(chan *opcua.PublishNotificationData, 16)
		sub, err := client.Subscribe(ctx, &opcua.SubscriptionParameters{Interval: 50 * time.Millisecond}, notify)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			unsub, cancelUnsub := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelUnsub()
			_ = sub.Cancel(unsub)
		})
		req := opcua.NewMonitoredItemCreateRequestWithDefaults(id, ua.AttributeIDValue, 1)
		_, err = sub.Monitor(ctx, ua.TimestampsToReturnBoth, req)
		Expect(err).NotTo(HaveOccurred())

		// The item's own first read, answered from the node rather than
		// from the hook that refuses every read.
		waitForChange(notify, int32(7))

		Expect(writeValue(client, id, int32(4200))).To(Equal(ua.StatusOK),
			"the write is honest: only the Read side has a hook")

		// This is the assertion the notification plumbing lives for.
		// Without it, deleting the announcement from store() leaves the
		// whole suite green.
		waitForChange(notify, int32(4200))

		Expect(v.Value()).To(Equal(int32(4200)))
		Expect(hit.Load()).To(BeZero(),
			"a hook answered a read no client made: the monitored item went through the hook")
	})
})

// waitForChange waits for a data change carrying want and fails if none
// arrives. It drains the channel rather than inspecting one notification,
// because a publish carries whatever items changed since the last one and the
// value being waited for need not be in the first.
func waitForChange(notify <-chan *opcua.PublishNotificationData, want any) {
	GinkgoHelper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case n := <-notify:
			Expect(n.Error).NotTo(HaveOccurred(), "the subscription itself failed")
			dc, ok := n.Value.(*ua.DataChangeNotification)
			if !ok {
				continue
			}
			for _, item := range dc.MonitoredItems {
				if item.Value != nil && item.Value.Value != nil && item.Value.Value.Value() == want {
					return
				}
			}
		case <-deadline:
			Fail(fmt.Sprintf("no data change carrying %v arrived within 5s", want))
		}
	}
}
