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
	"time"

	"github.com/gopcua/opcua/ua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Variable.Value", func() {
	// A spec watches the server-side truth while a client writes it: Value
	// runs on the spec's goroutine and the write on the server's, and the
	// race detector fails this spec if the two touch the stored value with
	// no lock between them.
	It("is safe beside a write", func() {
		_, client, v := startServer("Setpoint", int32(0))
		id := nodeID(v)

		done := make(chan error, 1)
		go func() {
			defer GinkgoRecover()
			for i := int32(1); i <= 20; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				resp, err := writeWithContext(ctx, client, id, i)
				cancel()
				if err == nil && resp.Results[0] != ua.StatusOK {
					err = resp.Results[0]
				}
				if err != nil {
					done <- fmt.Errorf("write %d: %w", i, err)
					return
				}
			}
			done <- nil
		}()

		// Load the value hard while the writes run. The loop is bounded by
		// Eventually rather than by the writer, so a writer that wedges
		// fails here instead of spinning for ever.
		var writeErr error
		finished := func() bool {
			for range 100 {
				_ = v.Value()
			}
			select {
			case writeErr = <-done:
				return true
			default:
				return false
			}
		}
		Eventually(finished, "60s", time.Millisecond).Should(BeTrue())
		Expect(writeErr).NotTo(HaveOccurred())
		Expect(v.Value()).To(Equal(int32(20)))
	})
})
