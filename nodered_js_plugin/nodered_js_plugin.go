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

package nodered_js_plugin

import (
	"context"
	"errors"
	"fmt"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/cache"
	"github.com/united-manufacturing-hub/benthos-umh/pkg/jsruntime"
)

// NodeREDJSProcessor defines the processor that wraps the JavaScript processor.
type NodeREDJSProcessor struct {
	program      *jsruntime.Program
	runner       *jsruntime.Runner
	originalCode string
	logger       *service.Logger
	cache        cache.Cache

	messagesProcessed *service.MetricCounter
	messagesDropped   *service.MetricCounter
}

// NewNodeREDJSProcessor creates a new NodeREDJSProcessor instance.
//
// code is the user's raw source; the wrap that makes a top-level return
// legal lives inside jsruntime.Compile. The same wrapped form is kept as
// originalCode, because the "Code:" section of an execution error logs the
// wrapped source and always has.
func NewNodeREDJSProcessor(code string, logger *service.Logger, metrics *service.Metrics, c cache.Cache) (*NodeREDJSProcessor, error) {
	// Compile the JavaScript code once
	program, err := jsruntime.Compile("nodered-fn.js", code)
	if err != nil {
		return nil, fmt.Errorf("failed to compile JavaScript code: %w", err)
	}

	processor := &NodeREDJSProcessor{
		program:           program,
		runner:            newRunner(logger, c),
		originalCode:      WrapScript(code),
		logger:            logger,
		cache:             c,
		messagesProcessed: metrics.NewCounter("messages_processed"),
		messagesDropped:   metrics.NewCounter("messages_dropped", "reason"),
	}

	return processor, nil
}

// newRunner builds the runner this plugin's messages run on, granting the
// three capabilities both plugins have always given a script. Built once,
// here; tag_processor builds the identical runner when it moves onto the
// package (5b), and a test in pkg/jsruntime asserts the two Granted() lists
// cannot drift apart.
func newRunner(logger *service.Logger, c cache.Cache) *jsruntime.Runner {
	return jsruntime.New(
		jsruntime.WithNodeRED(logger),
		jsruntime.WithCache(c),
		jsruntime.WithProtobuf(),
	)
}

// handleExecutionResult converts a JS return value into output messages, and
// reports how many drops it recorded itself.
//
// A nil return (the engine's null and undefined both export to Go nil) drops
// the message. An array fans out: a nil element is skipped silently, and an
// element that is not a usable message object is dropped loudly while its
// siblings still flow. in is the message the script read, used only to label
// those drops.
func (u *NodeREDJSProcessor) handleExecutionResult(returned any, in *service.Message) ([]*service.Message, int, jsruntime.DropReason, error) {
	// Handle null/undefined returns: drop (caller bumps messagesDropped).
	if returned == nil {
		return nil, 0, "", nil
	}

	if arr, ok := returned.([]any); ok {
		out := make([]*service.Message, 0, len(arr))
		recorded := 0
		for i, el := range arr {
			if el == nil {
				continue
			}
			msg, err := messageFromReturnValue(el)
			if err != nil {
				// Each element is an independent message: drop only this one, so
				// one bad record does not cost its siblings.
				jsruntime.RecordDrop(u.messagesDropped, u.logger, jsruntime.ReasonBadArrayElement, "nodered_js", "processSingleMessage", in,
					fmt.Errorf("array element %d: %w", i, err))
				recorded++
				continue
			}
			out = append(out, msg)
		}
		return out, recorded, "", nil
	}

	msg, err := messageFromReturnValue(returned)
	if err != nil {
		return nil, 0, jsruntime.ReasonBadReturn, err
	}
	return []*service.Message{msg}, 0, "", nil
}

// messageFromReturnValue builds a service.Message from a JS return value (map with payload/meta).
// NewMessage(nil) is safe: the engine wrapper (v2BatchedToV1Processor) restores input context onto outputs.
//
// This is where this plugin's payload policy lives, and it stays here on
// purpose: a returned object with no payload key carries NO payload out of
// nodered_js, while tag_processor substitutes the incoming payload. The
// parse (PayloadFrom/ApplyMeta) moved into the package; the decision did not.
func messageFromReturnValue(v any) (*service.Message, error) {
	newMsg := service.NewMessage(nil)
	if payload, ok := jsruntime.PayloadFrom(v); ok {
		newMsg.SetStructured(payload)
	}
	if err := jsruntime.ApplyMeta(v, newMsg); err != nil {
		return nil, err
	}
	return newMsg, nil
}

// RecordDrop drops a poisoned message loudly (bumps messages_dropped + Warn log); never errors or panics.
// Dropping (not forwarding) is intentional: errored messages lack umh_topic, so forwarding would nack the batch.
//
// Superseded by jsruntime.RecordDrop, which this forwards to. It stays until
// tag_processor migrates one commit later, and is deleted there. It carries no
// Deprecated: marker, because the only caller is in this repository and would
// fail its own lint for the one commit this wrapper exists. The reason stays a
// string because tag_processor's stages pass it through as one.
func RecordDrop(counter *service.MetricCounter, logger *service.Logger, reason string, plugin string, stage string, msg *service.Message, err error) {
	jsruntime.RecordDrop(counter, logger, jsruntime.DropReason(reason), plugin, stage, msg, err)
}

// ProcessBatch applies JS to each message. Per-message errors drop via RecordDrop;
// deliberate drops (null/undefined/empty/all-nil array) bump messages_dropped{reason=deliberate}.
//
// The output messages get their context.Context from the engine, not from this code.
// The context carries the SortGroup tag and the OpenTelemetry trace parent.
// Benthos wraps every batch processor in v2BatchedToV1Processor
// (internal/component/processor/auto_observed.go in github.com/redpanda-data/benthos/v4).
// The wrapper saves each input's context and, after this method returns, sets it on the outputs by index.
// Output i gets the context of input i, or of input 0 when there are fewer inputs than outputs.
// A batch where one input fans out or is dropped shifts the later outputs onto
// the wrong input's context (ENG-6427).
// A test of context or SortGroup handling needs a full service.NewStreamBuilder pipeline,
// because ProcessBatch alone runs without the wrapper (ENG-5256).
func (u *NodeREDJSProcessor) ProcessBatch(ctx context.Context, batch service.MessageBatch) ([]service.MessageBatch, error) {
	var resultBatch service.MessageBatch
	processedCount := 0

	for _, msg := range batch {
		if msg == nil {
			continue
		}
		processedMsgs, dropped, reason, err := u.processSingleMessage(ctx, msg)
		if err != nil {
			// Drop-loudly: the poisoned message is absent from the output
			// batch. The good messages flow.
			jsruntime.RecordDrop(u.messagesDropped, u.logger, reason, "nodered_js", "processSingleMessage", msg, err)
			continue
		}
		if dropped {
			u.messagesDropped.Incr(1, string(jsruntime.ReasonDeliberate))
			continue
		}
		resultBatch = append(resultBatch, processedMsgs...)
		processedCount += len(processedMsgs)
	}

	u.messagesProcessed.Incr(int64(processedCount))

	if len(resultBatch) == 0 {
		return []service.MessageBatch{}, nil
	}

	return []service.MessageBatch{resultBatch}, nil
}

// processSingleMessage runs JS on one message. Returns (messages, wasDropped, err, reason).
// wasDropped=true for null/undefined/empty returns; err non-nil for JS throw/infra/bad-return.
func (u *NodeREDJSProcessor) processSingleMessage(ctx context.Context, msg *service.Message) ([]*service.Message, bool, jsruntime.DropReason, error) {
	// Convert message to JS object, metadata merged in
	// defensive: AsBytes never errors as of benthos v4.74.0 (TODO upstream); kept for future-proofing
	jsMsg, err := jsruntime.MessageToJS(msg)
	if err != nil {
		u.logger.Warnf("%v\nOriginal message: %v", err, msg)
		return nil, false, jsruntime.ReasonInfraFailed, err
	}

	// Execute the compiled JavaScript program on the pooled runner.
	//
	// A bind failure on a pooled runtime whose globals a script made
	// read-only (ENG-8380) is reported as js_throw rather than
	// infra_failed: preparing a script's own globals is part of running
	// that script, not of the infrastructure around it, and it drops
	// exactly the one message either way. logJSError also prints the
	// user's code, which the old path did not.
	returned, err := u.runner.Run(ctx, u.program, jsMsg)
	if err != nil {
		u.logJSError(err, jsMsg)
		return nil, false, jsruntime.ReasonJSThrow, err
	}

	// Handle the execution result
	newMsgs, recorded, reason, err := u.handleExecutionResult(returned, msg)
	if err != nil {
		u.logger.Warnf("%v\nMessage content: %v\nReturned value: %v", err, jsMsg, returned)
		return nil, false, reason, err
	}

	if len(newMsgs) == 0 {
		// Deliberate only when nothing was rejected: if every element of an
		// array was malformed, handleExecutionResult already counted each one,
		// and calling it deliberate would both double-count and claim the user
		// meant it.
		return nil, recorded == 0, "", nil
	}

	return newMsgs, false, "", nil
}

// logJSError logs JavaScript execution errors with code context at Warn level.
// Warn (not Error) because umh-core's benthos FSM treats Error-level logs as deploy-blocking;
// a routine JS throw drops the message (RecordDrop Warns) but must not block the deploy.
func (u *NodeREDJSProcessor) logJSError(err error, jsMsg any) {
	var scriptErr *jsruntime.ScriptError
	if errors.As(err, &scriptErr) {
		u.logger.Warnf(`JavaScript execution failed:
Error: %v
Stack: %v
Code:
%v
Message content: %v`,
			scriptErr.Error(),
			scriptErr.Stack(),
			u.originalCode,
			jsMsg)
	} else {
		u.logger.Warnf(`JavaScript execution failed:
Error: %v
Code:
%v
Message content: %v`,
			err,
			u.originalCode,
			jsMsg)
	}
}

// Close gracefully shuts down the processor.
func (u *NodeREDJSProcessor) Close(_ context.Context) error {
	return u.cache.Close()
}

// NodeREDJSConfigSpec defines the configuration options for the nodered_js processor.
var NodeREDJSConfigSpec = service.NewConfigSpec().
	Version("1.0.0").
	Summary("A Node-RED style JavaScript processor.").
	Description("Executes user-defined JavaScript code to process messages in a format similar to Node-RED functions.").
	Field(service.NewStringField("code").
		Description("The JavaScript code to execute. The code should be a function that processes the message.").
		Example(`// Node-RED style function that returns the modified message
// Example 1: Return message as-is
return msg;

// Example 2: Modify message payload
msg.payload = msg.payload.toString().length;
return msg;

// Example 3: Create new message
var newMsg = { payload: msg.payload.length };
return newMsg;

// Example 4: Drop/stop processing this message
console.log("Dropping message");
return null;

// Example 5: Log message content
console.log("Processing message with payload:", msg.payload);
console.log("Message metadata:", msg.meta);

// Example 6: Modify metadata
msg.meta.processed = true;
msg.meta.count = (msg.meta.count || 0) + 1;
return msg;

// Example 7: Persistent counter across messages using cache
var count = 0;
if (cache.exists("count")) { count = cache.get("count"); }
count++;
cache.set("count", count);
msg.payload = count;
return msg;

// Example 8: Alarm state that only fires once per active condition
var alarmed = cache.exists("alarm_active") ? cache.get("alarm_active") : false;
if (msg.payload.value > 100 && !alarmed) {
  cache.set("alarm_active", true);
  msg.meta.alarm = "triggered";
  return msg;
}
if (msg.payload.value <= 100 && alarmed) {
  cache.set("alarm_active", false);
  msg.meta.alarm = "cleared";
  return msg;
}
return msg;`))

func newNodeREDJSProcessor(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchProcessor, error) {
	code, err := conf.FieldString("code")
	if err != nil {
		return nil, err
	}

	return NewNodeREDJSProcessor(code, mgr.Logger(), mgr.Metrics(), cache.NewMemoryStore(0))
}

func init() {
	err := service.RegisterBatchProcessor(
		"nodered_js",
		NodeREDJSConfigSpec,
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchProcessor, error) {
			return newNodeREDJSProcessor(conf, mgr)
		})
	if err != nil {
		panic(err)
	}
}
