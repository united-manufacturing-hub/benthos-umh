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
	"strings"
	"testing"
	"time"

	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"

	_ "github.com/united-manufacturing-hub/benthos-umh/tag_processor_plugin"
)

// runStream builds and runs a complete stream around conf and returns the
// error a user would see.
//
// Running it is the point. A processor is constructed lazily, when the stream
// starts, so neither AddProcessorYAML nor Build reaches the plugin's
// constructor: a config that cannot compile looks fine to both of them.
func runStream(t *testing.T, conf string) error {
	t.Helper()
	b := service.NewStreamBuilder()
	if _, err := b.AddProducerFunc(); err != nil {
		t.Fatalf("producer: %v", err)
	}
	if err := b.AddProcessorYAML(conf); err != nil {
		t.Fatalf("config did not parse: %v", err)
	}
	if err := b.AddConsumerFunc(func(context.Context, *service.Message) error { return nil }); err != nil {
		t.Fatalf("consumer: %v", err)
	}
	stream, err := b.Build()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- stream.Run(ctx) }()
	time.Sleep(300 * time.Millisecond)
	cancel()
	runErr := <-done
	if runErr != nil && !errors.Is(runErr, context.Canceled) && !errors.Is(runErr, context.DeadlineExceeded) {
		return runErr
	}
	return nil
}

const defaultsPreamble = `msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";`

// A stage whose last line is a // comment must start.
//
// RED before this change. tag_processor built its wrapper on one line, so the
// closing })() landed on the user's last line and the comment swallowed it:
// the plugin failed at construction and the whole bridge refused to start.
// It needs a YAML scalar that strips the trailing newline — |- or a quoted
// scalar — because the newline that | keeps happens to save it.
func TestAStageEndingInALineCommentStarts(t *testing.T) {
	for _, tc := range []struct{ name, conf string }{
		{"defaults", "\ntag_processor:\n  defaults: |-\n    " + defaultsPreamble + "\n    return msg; // trailing comment"},
		{"condition then", "\ntag_processor:\n  defaults: |-\n    " + defaultsPreamble + "\n    return msg;\n  conditions:\n    - if: msg.payload === 1\n      then: |-\n        return msg; // trailing comment"},
		{"advanced", "\ntag_processor:\n  defaults: |-\n    " + defaultsPreamble + "\n    return msg;\n  advancedProcessing: |-\n    return msg; // trailing comment"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := runStream(t, tc.conf); err != nil {
				t.Errorf("a stage ending in a line comment stopped the pipeline starting: %v", err)
			}
		})
	}
}

// tag_processor's users have always read the line they wrote, and
// must keep reading it: the new wrapper leaves its line numbers where they
// were. A pin, not a fix.
func TestCompileErrorStillNamesTheUsersLine(t *testing.T) {
	err := runStream(t, "\ntag_processor:\n  defaults: |\n    this is not javascript\n")
	if err == nil {
		t.Fatal("expected the pipeline to refuse to start")
	}
	if !strings.Contains(err.Error(), "Line 1:") {
		t.Errorf("the compile error does not place the user's line\n got: %v", err)
	}
}
