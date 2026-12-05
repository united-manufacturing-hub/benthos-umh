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

// Package probebehavior drives nodered_js and tag_processor through the public
// benthos config surface and records what a user can observe: the messages that
// come out and their metadata, what the plugins log while producing them, and
// the counters a dashboard reads.
//
// Each case is one subtest producing one line, compared against
// testdata/behavior.golden. Landing a behavior change means regenerating the
// file in the same commit:
//
//	go test ./probe_behavior/ -update
//
// so it arrives as a diff hunk in the pull request that causes it, and a
// reviewer reads the change instead of taking the author's word for it.
//
// It uses plain testing rather than Ginkgo because TestMain owns the -update
// flag and, after m.Run, fails on golden lines no case produced, and each case
// is one subtest named after its golden line.
//
// What the line records is the behavior after a normalization, so a green run
// is evidence and not a proof. ENG-8467 lists what this still cannot see.
//
// Two constraints on running it, both load-bearing:
//
// Do not add t.Parallel. Several cases observe which stages draw the same
// runtime back out of the sync.Pool. A sync.Pool is per-P and LIFO, so a
// released runtime goes to the next Get on the same P — which is what those
// cases measure, and what running cases concurrently destroys.
//
// Run it at the default GOGC. A pooled entry dies on its second GC, so under
// memory pressure the adjacency cases report a change that is not a regression.
// ENG-8128.
package probebehavior

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"

	_ "github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin"
	_ "github.com/united-manufacturing-hub/benthos-umh/tag_processor_plugin"
)

const (
	// caseTimeout bounds one case, so a hung stream fails that case instead of
	// the whole test binary.
	caseTimeout = 8 * time.Second
	// settleTime is waited after the last delivery, so log lines and counters
	// that trail it are recorded before the stream stops.
	settleTime = 600 * time.Millisecond

	// outBudget caps the OUT part of a line and an error.
	outBudget = 400
	// logBudget is larger than outBudget because one plugin error log (script
	// code and message content) is longer, and a cut that ate the drop reason
	// would hide what LOG is there for.
	logBudget = 2000
	// metaValueBudget caps one metadata value, such as a stack trace.
	metaValueBudget = 120

	// caseNameWidth pads the case name so the golden file's columns line up.
	caseNameWidth = 40
)

// topicMeta sets the metadata tag_processor builds the UNS topic from. Most
// tag_processor cases open their defaults stage with it, so the rest of the
// script is what the case is about.
const topicMeta = `msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";`

// probeCase is one golden line: a processor config and the payloads pushed
// through it.
type probeCase struct {
	name     string
	config   string            // YAML of the one processor under test
	inputs   []any             // structured payloads, one message each, in order
	meta     map[string]string // stamped onto every input message
	counters bool              // record the processor's counters in the line
}

// observation is what a user can see from one run of a probeCase.
type observation struct {
	out      []string // rendered messages, in delivery order
	logs     []string // the processor's own log lines
	counters string   // the processor's counters, rendered; "" when none
	err      error    // the stream failed to build, start or run
}

// report runs the common case: payloads only, no input metadata, no counters.
func report(t *testing.T, name string, config string, inputs []any) {
	reportCase(t, probeCase{name: name, config: config, inputs: inputs})
}

// reportCase runs c as its own subtest, so a failure names the case and the
// others still run.
func reportCase(t *testing.T, c probeCase) {
	t.Run(c.name, func(t *testing.T) {
		check(t, c.name, c.line(observe(c)))
	})
}

// line renders o as c's golden line.
func (c probeCase) line(o observation) string {
	// Which pooled goroutine writes a log line first is timing, so the lines
	// are sorted. Sorting keeps the multiset: a line emitted twice stays twice.
	logs := append([]string(nil), o.logs...)
	sort.Strings(logs)
	logStr := oneLineMax(strings.Join(logs, " | "), logBudget)
	if logStr == "" {
		logStr = "<none>"
	}
	// The messages are not sorted: the order they leave the processor in is
	// behavior a consumer sees, and a change that reorders a fan-out would
	// otherwise sort back to the same line.
	out := append([]string(nil), o.out...)
	if c.counters {
		counters := o.counters
		if counters == "" {
			counters = "<none>"
		}
		out = append(out, "counters: "+counters)
	}
	outStr := oneLineMax(strings.Join(out, " | "), outBudget)
	if o.err != nil {
		// The messages delivered before the error are kept: they reached the
		// consumer.
		return fmt.Sprintf("CASE %-*s ERROR %s OUT %s LOG %s", caseNameWidth, c.name, oneLineMax(o.err.Error(), outBudget), outStr, logStr)
	}
	return fmt.Sprintf("CASE %-*s OUT   %s LOG %s", caseNameWidth, c.name, outStr, logStr)
}

// observe builds a one-processor stream for c, pushes c's inputs through it
// and records what came out.
func observe(c probeCase) observation {
	logs := &collector{}
	delivered := &collector{}
	counters := &counterSink{seen: map[string]int64{}}
	err := runStream(c, logs, delivered, counters)
	return observation{
		out:      delivered.snapshot(),
		logs:     logs.snapshot(),
		counters: counters.rendered(),
		err:      err,
	}
}

// runStream runs c's stream until every input was delivered or rejected.
// service.StreamBuilder.Build constructs nothing: the processor is built when
// the stream starts, so a bad config shows up only after Run.
func runStream(c probeCase, logs *collector, delivered *collector, counters *counterSink) (err error) {
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("PANIC: %v", r)
		}
	}()
	env := service.NewEnvironment()
	if err := env.RegisterMetricsExporter("probemetrics", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) {
			return counters, nil
		}); err != nil {
		return err
	}
	b := env.NewStreamBuilder()
	b.SetLogger(slog.New(&captureHandler{sink: logs}))
	if err := b.SetMetricsYAML("probemetrics: {}"); err != nil {
		return err
	}
	producer, err := b.AddProducerFunc()
	if err != nil {
		return err
	}
	if err := b.AddProcessorYAML(c.config); err != nil {
		return err
	}
	if err := b.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		delivered.add(renderMessage(m, start))
		return nil
	}); err != nil {
		return err
	}
	stream, err := b.Build()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), caseTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- stream.Run(ctx) }()
	for _, p := range c.inputs {
		m := service.NewMessage(nil)
		m.SetStructured(p)
		for k, v := range c.meta {
			m.MetaSetMut(k, v)
		}
		if err := producer(ctx, m); err != nil {
			if runErr := <-done; runErr != nil {
				return runErr
			}
			return err
		}
	}
	time.Sleep(settleTime)
	cancel()
	if runErr := <-done; runErr != nil && !errors.Is(runErr, context.Canceled) && !errors.Is(runErr, context.DeadlineExceeded) {
		return runErr
	}
	return nil
}

// wallClockTS stands in for a payload timestamp_ms that tag_processor read
// from the clock.
const wallClockTS = "<ts:ms-now>"

// renderMessage turns one delivered message into the text a golden line
// carries. Metadata is recorded as key=value, not as a bare key list, because
// what umh_topic or data_contract says is the most user-visible thing
// tag_processor produces. since is when the case started; see renderPayload.
func renderMessage(m *service.Message, since time.Time) string {
	var part string
	if s, err := m.AsStructured(); err == nil {
		part = renderPayload(s, since)
	} else if bs, err := m.AsBytes(); err == nil {
		part = "bytes:" + string(bs)
	} else {
		part = "bytes-error:" + err.Error()
	}
	var pairs []string
	_ = m.MetaWalk(func(k, v string) error {
		pairs = append(pairs, k+"="+oneLineMax(v, metaValueBudget))
		return nil
	})
	sort.Strings(pairs)
	return part + " meta=[" + strings.Join(pairs, ",") + "]"
}

// renderPayload renders s as JSON with sorted keys, so 1 and "1" differ.
//
// A top-level timestamp_ms that is an int64 of Unix milliseconds between since
// and now is rendered as wallClockTS, because tag_processor read it from the
// clock. Anything else stays raw: a timestamp in seconds, of another type or
// taken from the input changes the line.
func renderPayload(s any, since time.Time) string {
	if mm, ok := s.(map[string]any); ok {
		if ts, ok := mm["timestamp_ms"].(int64); ok && ts >= since.UnixMilli() && ts <= time.Now().UnixMilli() {
			cp := make(map[string]any, len(mm))
			for k, v := range mm {
				cp[k] = v
			}
			cp["timestamp_ms"] = wallClockTS
			s = cp
		}
	}
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false) // keep <, > and & readable in the golden file
	if err := enc.Encode(s); err != nil {
		return fmt.Sprintf("unencodable:%v (%v)", s, err)
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// oneLineMax flattens s to one line and caps it at limit bytes. The marker
// carries how many bytes were cut, because a cap that just ends in "…" hides
// every change past the cut: a change that appends one more log line to a
// nearly full LOG would leave the truncated text identical.
func oneLineMax(s string, limit int) string {
	s = strings.ReplaceAll(s, "\n", "\\n")
	s = strings.ReplaceAll(s, "\t", " ")
	if len(s) > limit {
		s = fmt.Sprintf("%s…(+%d)", s[:limit], len(s)-limit)
	}
	return s
}

// collector is a list of lines that several goroutines append to.
type collector struct {
	mu    sync.Mutex
	lines []string
}

func (c *collector) add(line string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, line)
}

func (c *collector) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.lines...)
}

// captureHandler keeps the log records the processor under test emits: the
// plugin's own logs and what the user's script writes through console. Benthos
// stamps a "path" attribute on each logger it derives, and only records whose
// path is under root.pipeline.processors are kept. That drops benthos plumbing
// such as the inproc lines, which carry a fresh UUID on every run.
type captureHandler struct {
	sink  *collector
	attrs []slog.Attr
}

// Enabled keeps every level: console.debug reaches the handler as DEBUG, so
// level is not a filter here.
func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	fromProcessor := false
	for _, a := range h.attrs {
		if a.Key == "path" && strings.HasPrefix(a.Value.String(), "root.pipeline.processors") {
			fromProcessor = true
			break
		}
	}
	if !fromProcessor {
		return nil
	}
	// The level is kept because console.log, console.warn and console.error
	// differ only by it. TrimRight keeps a message ending in "\n" from
	// differing by whitespace.
	h.sink.add(r.Level.String() + ":" + strings.TrimRight(r.Message, "\n"))
	return nil
}

// WithAttrs returns a handler on the same sink: benthos derives the
// processor's logger with slog.With, and the path attribute arrives here.
func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &captureHandler{sink: h.sink, attrs: append(append([]slog.Attr(nil), h.attrs...), attrs...)}
}

// WithGroup does not affect which records are kept, so the handler is reused.
func (h *captureHandler) WithGroup(string) slog.Handler { return h }

// counterSink records every counter the processor under test increments.
// Benthos labels the processor's metrics with the path
// root.pipeline.processors.0 (and an empty leading label), and only counters
// carrying that path are kept: plugin counters, not benthos plumbing. Each is
// rendered as name{userLabel}=count, the shape a dashboard keyed on the counter
// name and the drop reason reads.
type counterSink struct {
	mu   sync.Mutex
	seen map[string]int64 // "name{label}" -> total increments
}

func (s *counterSink) NewCounterCtor(name string, _ ...string) service.MetricsExporterCounterCtor {
	return func(labelValues ...string) service.MetricsExporterCounter {
		return &sinkCounter{sink: s, name: name, labelValues: labelValues}
	}
}

func (s *counterSink) NewTimerCtor(string, ...string) service.MetricsExporterTimerCtor {
	return func(...string) service.MetricsExporterTimer { return noopTimer{} }
}

func (s *counterSink) NewGaugeCtor(string, ...string) service.MetricsExporterGaugeCtor {
	return func(...string) service.MetricsExporterGauge { return noopGauge{} }
}

func (s *counterSink) Close(context.Context) error { return nil }

// rendered returns the counters seen, sorted, as one line, or "" when none.
func (s *counterSink) rendered() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for k := range s.seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, s.seen[k]))
	}
	return strings.Join(parts, " ")
}

type sinkCounter struct {
	sink        *counterSink
	name        string
	labelValues []string
}

func (c *sinkCounter) Incr(n int64) {
	fromProcessor := false
	var userLabels []string
	for _, v := range c.labelValues {
		if strings.HasPrefix(v, "root.pipeline.processors") {
			fromProcessor = true
			continue
		}
		if v == "" {
			continue
		}
		userLabels = append(userLabels, v)
	}
	if !fromProcessor {
		return
	}
	key := c.name
	if len(userLabels) > 0 {
		key = c.name + "{" + strings.Join(userLabels, ",") + "}"
	}
	c.sink.mu.Lock()
	c.sink.seen[key] += n
	c.sink.mu.Unlock()
}

func (c *sinkCounter) IncrFloat64(n float64) { c.Incr(int64(n)) }

type noopTimer struct{}

func (noopTimer) Timing(int64) {}

type noopGauge struct{}

func (noopGauge) Set(int64) {}

func TestBehavior(t *testing.T) {
	// The line and column a user sees for a throw on their first line.
	report(t, "nodered/line-of-user-line-1", `
nodered_js:
  code: |
    try { throw new Error("boom"); } catch (e) { msg.payload = String(e.stack); return msg; }
`, []any{1})

	report(t, "tagproc/defaults-line-of-line-1", `
tag_processor:
  defaults: |
    try { throw new Error("boom"); } catch (e) { msg.meta.loc = String(e.stack); }
    `+topicMeta+`
    msg.payload = msg.meta.loc;
    return msg;
`, []any{1})

	report(t, "tagproc/advanced-line-of-line-1", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return msg;
  advancedProcessing: |
    try { throw new Error("boom"); } catch (e) { msg.payload = String(e.stack); }
    return msg;
`, []any{1})

	// A stage whose last line is a // comment.
	report(t, "tagproc/defaults-ends-in-comment", `
tag_processor:
  defaults: |
    `+topicMeta+`
    msg.payload = "ok";
    return msg; // trailing comment
`, []any{1})

	report(t, "nodered/ends-in-comment", `
nodered_js:
  code: |
    msg.payload = "ok";
    return msg; // trailing comment
`, []any{1})

	report(t, "tagproc/then-ends-in-comment", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return msg;
  conditions:
    - if: msg.payload === 1
      then: |
        msg.payload = "then-ok";
        return msg; // trailing comment
`, []any{1})

	report(t, "tagproc/if-ends-in-comment", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return msg;
  conditions:
    - if: msg.payload === 1 // trailing comment
      then: |
        msg.payload = "then-ok";
        return msg;
`, []any{1})

	// The same, with |- so YAML strips the trailing newline and the user's
	// last line is the comment, with nothing after it.
	report(t, "tagproc/defaults-comment-nonewline", `
tag_processor:
  defaults: |-
    `+topicMeta+`
    msg.payload = "ok";
    return msg; // trailing comment
`, []any{1})

	report(t, "nodered/comment-nonewline", `
nodered_js:
  code: |-
    msg.payload = "ok";
    return msg; // trailing comment
`, []any{1})

	report(t, "tagproc/then-comment-nonewline", `
tag_processor:
  defaults: |-
    `+topicMeta+`
    return msg;
  conditions:
    - if: msg.payload === 1
      then: |-
        msg.payload = "then-ok";
        return msg; // trailing comment
`, []any{1})

	report(t, "tagproc/advanced-comment-nonewline", `
tag_processor:
  defaults: |-
    `+topicMeta+`
    return msg;
  advancedProcessing: |-
    msg.payload = "ok";
    return msg; // trailing comment
`, []any{1})

	// The first message of a fresh processor runs on a clean globalThis. Whether
	// a later message sees a global an earlier one left is pool timing, so the
	// later messages report a payload that does not depend on it (ENG-8467).
	report(t, "nodered/global-fresh-first-run", `
nodered_js:
  code: |
    globalThis.leaked = 1;
    if (msg.payload === 0) {
      msg.payload = (globalThis.leaked === 1 && typeof globalThis.somethingElse === "undefined")
        ? "fresh-env-first-run" : "broken-env-first-run";
    } else {
      msg.payload = "ran";
    }
    return msg;
`, []any{0, 1, 2})

	// A global left by defaults, seen by advanced in the same message.
	report(t, "tagproc/global-defaults-to-advanced", `
tag_processor:
  defaults: |
    `+topicMeta+`
    globalThis.crossStage = "set-in-defaults";
    return msg;
  advancedProcessing: |
    msg.payload = (typeof globalThis.crossStage === "undefined") ? "absent" : globalThis.crossStage;
    return msg;
`, []any{1})

	// A global left by defaults, seen by the condition's if expression.
	report(t, "tagproc/global-defaults-to-if", `
tag_processor:
  defaults: |
    `+topicMeta+`
    globalThis.seenByIf = "set-in-defaults";
    return msg;
  conditions:
    - if: typeof globalThis.seenByIf !== "undefined"
      then: |
        msg.payload = "if-saw-it";
        return msg;
  advancedProcessing: |
    if (msg.payload !== "if-saw-it") { msg.payload = "if-did-not-see-it"; }
    return msg;
`, []any{1})

	// The msg of one run must not reach the next.
	report(t, "nodered/msg-does-not-leak", `
nodered_js:
  code: |
    msg.payload = (typeof msg.payload === "undefined") ? "undef" : msg.payload;
    return msg;
`, []any{1, 2})

	// eval, and the environment a script can reach.
	report(t, "nodered/eval-allowed", `
nodered_js:
  code: |
    msg.payload = eval("40 + 2");
    return msg;
`, []any{1})

	report(t, "nodered/env-globals", `
nodered_js:
  code: |
    msg.payload = [typeof console, typeof cache, typeof protobuf, typeof setTimeout, typeof require, typeof Function].join(",");
    return msg;
`, []any{1})

	report(t, "tagproc/env-globals", `
tag_processor:
  defaults: |
    `+topicMeta+`
    msg.payload = [typeof console, typeof cache, typeof protobuf, typeof setTimeout, typeof require, typeof Function].join(",");
    return msg;
`, []any{1})

	// Drops and fan-out.
	report(t, "nodered/return-null-drops", `
nodered_js:
  code: |
    return null;
`, []any{1})

	report(t, "nodered/return-array-fans-out", `
nodered_js:
  code: |
    return [{payload: "a"}, {payload: "b"}];
`, []any{1})

	report(t, "tagproc/return-null-drops", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return null;
`, []any{1})

	report(t, "tagproc/return-array-fans-out", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return [msg, msg];
`, []any{1})

	// An uncaught throw drops the message, and the stream keeps running.
	report(t, "nodered/throw-drops-then-continues", `
nodered_js:
  code: |
    if (msg.payload === 1) { throw new Error("boom"); }
    return msg;
`, []any{1, 2})

	report(t, "tagproc/throw-drops-then-continues", `
tag_processor:
  defaults: |
    `+topicMeta+`
    if (msg.payload === 1) { throw new Error("boom"); }
    return msg;
`, []any{1, 2})

	// A top-level return is what the wrap exists for.
	report(t, "nodered/top-level-return", `
nodered_js:
  code: |
    return {payload: "top-level"};
`, []any{1})

	// Strict mode is on for the wrapped stages.
	report(t, "nodered/strict-mode", `
nodered_js:
  code: |
    try { undeclaredAssignment = 1; msg.payload = "sloppy"; }
    catch (e) { msg.payload = "strict:" + e.name; }
    return msg;
`, []any{1})

	report(t, "tagproc/if-strict-mode", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return msg;
  conditions:
    - if: (function(){ try { sloppyFromIf = 1; return true; } catch (e) { return false; } })()
      then: |
        msg.payload = "if-was-sloppy";
        return msg;
`, []any{1})

	// A compile error refuses to start, with the message a user reads.
	report(t, "nodered/compile-error", `
nodered_js:
  code: |
    this is not javascript
`, []any{1})

	report(t, "tagproc/compile-error-defaults", `
tag_processor:
  defaults: |
    this is not javascript
`, []any{1})

	report(t, "tagproc/compile-error-if", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return msg;
  conditions:
    - if: "this is not javascript"
      then: |
        return msg;
`, []any{1})

	// When the offending token is the wrapper's closing brace, goja reports a
	// position in the wrapped program, not in the user's script: this one-line
	// script is faulted at line 3.
	report(t, "nodered/compile-error-at-end", `
nodered_js:
  code: |
    msg.payload = 1 +
`, []any{1})

	// A throw inside a condition's then logs no code: the plugin maps only
	// defaults and advancedProcessing back to their source, so then falls
	// through to a placeholder. Compare tagproc/throw-logged.
	report(t, "tagproc/then-throw-logged", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return msg;
  conditions:
    - if: msg.payload === 1
      then: |
        console.log("before-throw");
        throw new Error("boom");
`, []any{1})

	// cache is the supported way to carry a value across stages and messages
	// (docs/processing/tag-processor.md); unlike a global, it does not depend on
	// which pooled runtime a stage draws. The value is written whole: cache has
	// no atomic increment, so a counter would lose counts at pipeline
	// concurrency, which this one-at-a-time probe cannot show.
	report(t, "tagproc/cache-across-stages", `
tag_processor:
  defaults: |
    `+topicMeta+`
    cache.set("contract", msg.meta.data_contract);
    return msg;
  advancedProcessing: |
    msg.payload = cache.exists("contract") ? cache.get("contract") : "absent";
    return msg;
`, []any{1, 1})

	// The cache survives across messages. Written whole rather than
	// incremented, for the reason given on tagproc/cache-across-stages.
	report(t, "nodered/cache-across-messages", `
nodered_js:
  code: |
    msg.payload = cache.exists("seen") ? "again" : "first";
    cache.set("seen", "yes");
    return msg;
`, []any{1, 1, 1})

	// The console binding: what a script logs, at which level, with the object
	// formatting a user sees. One case per level, so a diff shows which moved.
	report(t, "nodered/console-log", `
nodered_js:
  code: |
    console.log("log:", 1, {a: 1});
    return msg;
`, []any{1})

	report(t, "nodered/console-warn", `
nodered_js:
  code: |
    console.warn("warn:", "w");
    return msg;
`, []any{1})

	report(t, "nodered/console-error", `
nodered_js:
  code: |
    console.error("error:", "e");
    return msg;
`, []any{1})

	report(t, "nodered/console-debug", `
nodered_js:
  code: |
    console.debug("debug:", "d");
    return msg;
`, []any{1})

	report(t, "tagproc/console-log", `
tag_processor:
  defaults: |
    `+topicMeta+`
    console.log("log:", 1, {a: 1});
    return msg;
`, []any{1})

	report(t, "tagproc/console-warn", `
tag_processor:
  defaults: |
    `+topicMeta+`
    console.warn("warn:", "w");
    return msg;
`, []any{1})

	report(t, "tagproc/console-error", `
tag_processor:
  defaults: |
    `+topicMeta+`
    console.error("error:", "e");
    return msg;
`, []any{1})

	// An uncaught throw lands in the plugin's error and drop logs. The
	// line-of-user-line-1 and throw-drops-then-continues cases throw too, but
	// mix it with other behavior; these give the log surface a case of its own.
	report(t, "nodered/throw-logged", `
nodered_js:
  code: |
    console.log("before-throw");
    throw new Error("boom");
`, []any{1})

	report(t, "tagproc/throw-logged", `
tag_processor:
  defaults: |
    `+topicMeta+`
    console.log("before-throw");
    throw new Error("boom");
`, []any{1})

	// A script returning an object with no payload key: the message survives
	// with its metadata and an empty payload instead of vanishing.
	report(t, "nodered/return-no-payload-key", `
nodered_js:
  code: |
    return {meta: {a: "1"}};
`, []any{1})

	report(t, "tagproc/return-no-payload-key", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return {meta: msg.meta};
`, []any{1})

	// An array with one malformed element. These pin that a bad element drops
	// its good siblings too (nodered_js for both kinds, tag_processor for a
	// non-object element); ENG-8373 will change these lines. Two kinds per
	// plugin, because they take different code paths.
	report(t, "nodered/array-bad-meta-element", `
nodered_js:
  code: |
    return [{payload: {ok: 1}}, {payload: {ok: 2}, meta: "not-an-object"}];
`, []any{1})

	report(t, "nodered/array-bad-object-element", `
nodered_js:
  code: |
    return [{payload: {ok: 1}}, 42];
`, []any{1})

	report(t, "tagproc/array-bad-meta-element", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return [{payload: {ok: 1}, meta: msg.meta}, {payload: {ok: 2}, meta: "not-an-object"}];
`, []any{1})

	report(t, "tagproc/array-bad-object-element", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return [{payload: {ok: 1}, meta: msg.meta}, 42];
`, []any{1})

	// An array whose every element is malformed. These pin the whole array as
	// one messages_dropped{bad_array_element}=1, and no deliberate drop;
	// ENG-8373 will change these lines. Counters show the deliberate drop,
	// which writes no log line.
	reportCase(t, probeCase{name: "nodered/array-all-bad-elements", counters: true, inputs: []any{1}, config: `
nodered_js:
  code: |
    return [42, 43];
`})

	reportCase(t, probeCase{name: "tagproc/array-all-bad-elements", counters: true, inputs: []any{1}, config: `
tag_processor:
  defaults: |
    ` + topicMeta + `
    return [42, 43];
`})

	// The counters a stream run bumps for one message through a one-stage
	// config, so the gate covers what a dashboard sees and not only messages
	// and logs.
	reportCase(t, probeCase{name: "nodered/metrics-one-message", counters: true, inputs: []any{1}, config: `
nodered_js:
  code: |
    msg.payload = "ok";
    return msg;
`})

	reportCase(t, probeCase{name: "tagproc/metrics-one-message", counters: true, inputs: []any{1}, config: `
tag_processor:
  defaults: |
    ` + topicMeta + `
    msg.payload = "ok";
    return msg;
`})

	// A script that makes console read-only poisons its pooled runtime
	// (clearVMState resets only msg), and the next stage of the same message
	// fails to bind console. These pin the drop as reason=infra_failed with no
	// user code in the log; ENG-8282 will change these lines.
	report(t, "tagproc/poison-advanced-bind", `
tag_processor:
  defaults: |
    `+topicMeta+`
    Object.defineProperty(globalThis, "console", {value: 1, writable: false, configurable: false});
    return msg;
  advancedProcessing: |
    msg.payload = "advanced-ran";
    return msg;
`, []any{1})

	report(t, "tagproc/poison-if-bind", `
tag_processor:
  defaults: |
    `+topicMeta+`
    Object.defineProperty(globalThis, "console", {value: 1, writable: false, configurable: false});
    return msg;
  conditions:
    - if: msg.payload === 1
      then: |
        msg.payload = "then-ran";
        return msg;
`, []any{1})

	// A script that returns nothing drops the message silently, in both
	// plugins; ENG-8128 keeps it. return-null-drops pins `return null`; this is
	// what a user who forgot the return writes.
	report(t, "nodered/returns-nothing-drops", `
nodered_js:
  code: |
    msg.payload = "set-but-never-returned";
`, []any{1})

	report(t, "tagproc/returns-nothing-drops", `
tag_processor:
  defaults: |
    `+topicMeta+`
    msg.payload = "set-but-never-returned";
`, []any{1})

	// The output timestamp comes from the timestamp_ms metadata, as Unix
	// milliseconds or RFC 3339, then from timestamp. These are recorded
	// verbatim, so a change in unit or precedence changes the line.
	reportCase(t, probeCase{name: "tagproc/timestamp-from-unix-ms", inputs: []any{1}, meta: map[string]string{"timestamp_ms": "1700000000123"}, config: `
tag_processor:
  defaults: |
    ` + topicMeta + `
    return msg;
`})

	reportCase(t, probeCase{name: "tagproc/timestamp-from-rfc3339", inputs: []any{1}, meta: map[string]string{"timestamp_ms": "2023-11-14T22:13:20.123Z"}, config: `
tag_processor:
  defaults: |
    ` + topicMeta + `
    return msg;
`})

	reportCase(t, probeCase{name: "tagproc/timestamp-from-timestamp-meta", inputs: []any{1}, meta: map[string]string{"timestamp": "1700000000123"}, config: `
tag_processor:
  defaults: |
    ` + topicMeta + `
    return msg;
`})

	// A script sets the timestamp as metadata like any other field.
	report(t, "tagproc/timestamp-set-by-script", `
tag_processor:
  defaults: |
    `+topicMeta+`
    msg.meta.timestamp_ms = "1700000000123";
    return msg;
`, []any{1})

	// A timestamp that does not parse is logged and replaced by the clock.
	reportCase(t, probeCase{name: "tagproc/timestamp-unparsable-uses-clock", inputs: []any{1}, meta: map[string]string{"timestamp_ms": "yesterday"}, config: `
tag_processor:
  defaults: |
    ` + topicMeta + `
    return msg;
`})

	// tag_processor stamps _initialMetadata and _incomingKeys before a script
	// runs, so the script sees them and they leave on the wire (ENG-8350). The
	// incoming key keeps _incomingKeys from traveling empty.
	reportCase(t, probeCase{name: "tagproc/script-sees-own-metadata", inputs: []any{1}, meta: map[string]string{"source": "upstream"}, config: `
tag_processor:
  defaults: |
    ` + topicMeta + `
    msg.payload = Object.keys(msg.meta).sort().join(",");
    return msg;
`})
}

// TestBehaviorStageAdjacency gates which of tag_processor's stages see each
// other's JavaScript globals through the runtime pool.
func TestBehaviorStageAdjacency(t *testing.T) {
	// A global set by a condition's if, read by its then in the same message.
	// processConditionForMessageWithProgram holds the if's runtime while then
	// runs, so then draws another one and the global is absent by construction.
	// ENG-8128 will change this line.
	report(t, "tagproc/global-if-to-then", `
tag_processor:
  defaults: |
    `+topicMeta+`
    return msg;
  conditions:
    - if: '(globalThis.fromIf = "if", true)'
      then: |
        msg.payload = (typeof globalThis.fromIf === "undefined") ? "then-global-absent" : "then-saw-if-global";
        return msg;
`, []any{1})

	// Not gated: defaults -> then. Whether that global carries depends on two
	// chained pool adjacencies, so it flaps under GC pressure (ENG-8467).
	// defaults -> if is pinned by tagproc/global-defaults-to-if.
}
