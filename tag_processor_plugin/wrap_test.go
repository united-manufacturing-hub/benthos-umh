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

package tag_processor_plugin_test

import (
	"context"
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// processOne runs a stream with conf as its only processor, sends one message
// with the given payload and returns the message the consumer receives. If the
// stream fails to start (a processor is constructed only when the stream
// runs, so Build does not see a script that fails to compile), it returns the
// error stream.Run returned and a nil message.
func processOne(conf string, payload string) (*service.Message, error) {
	GinkgoHelper()
	b := service.NewStreamBuilder()
	send, err := b.AddProducerFunc()
	Expect(err).NotTo(HaveOccurred())
	Expect(b.AddProcessorYAML(conf)).To(Succeed())

	received := make(chan *service.Message, 1)
	Expect(b.AddConsumerFunc(func(_ context.Context, msg *service.Message) error {
		received <- msg
		return nil
	})).To(Succeed())

	stream, err := b.Build()
	Expect(err).NotTo(HaveOccurred())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	runErr := make(chan error, 1)
	go func() { runErr <- stream.Run(ctx) }()
	go func() { _ = send(ctx, service.NewMessage([]byte(payload))) }()

	select {
	case msg := <-received:
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		Expect(stream.Stop(stopCtx)).To(Succeed())
		return msg, nil
	case err := <-runErr:
		Expect(err).To(HaveOccurred(), "the stream stopped without an error before delivering the message")
		return nil, err
	case <-ctx.Done():
		Fail("timed out waiting for the message or a stream error")
		return nil, errors.New("unreachable")
	}
}

const defaultsPreamble = `msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "from_defaults";`

var _ = Describe("Wrapping a stage's script", func() {
	// The YAML uses |- so the stage's source ends in the comment, with no
	// trailing newline after it.
	DescribeTable("a stage whose last line is a // comment starts and runs",
		func(conf string, wantTopic string) {
			msg, err := processOne(conf, "1")
			Expect(err).NotTo(HaveOccurred())
			topic, ok := msg.MetaGet("umh_topic")
			Expect(ok).To(BeTrue())
			Expect(topic).To(Equal(wantTopic))
		},
		Entry("defaults",
			"tag_processor:\n  defaults: |-\n    "+defaultsPreamble+"\n    return msg; // trailing comment",
			"umh.v1.a.b._raw.from_defaults"),
		Entry("condition then",
			"tag_processor:\n  defaults: |-\n    "+defaultsPreamble+"\n    return msg;\n  conditions:\n    - if: msg.payload === 1\n      then: |-\n        msg.meta.tag_name = \"from_then\";\n        return msg; // trailing comment",
			"umh.v1.a.b._raw.from_then"),
		Entry("advancedProcessing",
			"tag_processor:\n  defaults: |-\n    "+defaultsPreamble+"\n    return msg;\n  advancedProcessing: |-\n    msg.meta.tag_name = \"from_advanced\";\n    return msg; // trailing comment",
			"umh.v1.a.b._raw.from_advanced"),
	)

	// Line 1 is the user's first line. Column 31 is the user's column 6 (the
	// unexpected "is") plus the 25 characters of the wrapper's
	// "(function(){'use strict';" prefix, which shares the user's first line.
	It("reports a compile error on the user's line, at the wrapper-offset column", func() {
		_, err := processOne("tag_processor:\n  defaults: |\n    this is not javascript\n", "1")
		Expect(err).To(MatchError(ContainSubstring("Line 1:31 Unexpected identifier")))
	})
})
