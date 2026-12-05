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
// What the line records is the behavior after a normalisation, so a green run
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

// logCapture keeps the slog records the configured processor itself emits —
// i.e. the plugin's own warnings and everything the user's script writes
// through the console binding.
//
// Source filtering is structural, not by message text: benthos stamps each
// logger with a "path" attribute as it is derived down the config tree, and a
// record coming from the processor carries path=root.pipeline.processors.N.
// Only those are kept. Everything else is benthos plumbing — most visibly the
// inproc input/output lines ("Receiving inproc messages from ID: <uuid>",
// "Sending inproc messages to ID: <uuid>"), which carry a fresh UUID on every
// run; letting them through would make every diff noise. Filtering on the
// path attribute also excludes any plumbing line we have not seen yet, on any
// level, without having to enumerate message texts.
type logCapture struct {
	mu    sync.Mutex
	lines []string
}

// handler returns the root slog.Handler for b.SetLogger. Records are collected
// from derived handlers too: benthos derives the processor's logger via
// slog.With, so WithAttrs/WithName must return handlers that still point at
// the same sink (a handler that returns itself would work only by accident).
func (c *logCapture) handler() *captureHandler {
	return &captureHandler{sink: c}
}

func (c *logCapture) add(line string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, line)
}

// snapshot copies the collected lines under the lock. It is read only after
// the stream has stopped, but the lock keeps that assumption cheap to verify.
func (c *logCapture) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.lines...)
}

type captureHandler struct {
	sink  *logCapture
	attrs []slog.Attr
}

// Enabled keeps every level: console.debug reaches the handler as DEBUG, and
// the two inproc plumbing lines are INFO, so level is not a filter here.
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
	// Level is user-visible (console.log vs console.warn vs console.error
	// differ only by it), so keep it in the line. The inproc plumbing lines
	// end in a stray "\n" (their format strings do); TrimRight keeps any
	// processor line that might do the same from differing by whitespace.
	h.sink.add(r.Level.String() + ":" + strings.TrimRight(r.Message, "\n"))
	return nil
}

func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	c := &captureHandler{sink: h.sink}
	c.attrs = append(append([]slog.Attr(nil), h.attrs...), attrs...)
	return c
}

// WithName/WithGroup: benthos never calls these on the adapter, and neither
// affects which records reach the sink; a passthrough is enough here.
func (h *captureHandler) WithName(string) slog.Handler  { return h }
func (h *captureHandler) WithGroup(string) slog.Handler { return h }

// run builds a one-processor stream, pushes msgs through it and returns the
// messages that came out plus the log lines the processor emitted, or the
// construction error. Remember: service.StreamBuilder.Build() constructs
// nothing; the processor is built when the stream starts, so a bad config is
// only visible once Run has been called — which this does.
// runMeta is run with metadata stamped onto every input message. run passes
// nil, so the pre-existing cases are byte-identical to before this hook
// existed; only the cases that need incoming metadata pass a map.
func runMeta(yaml string, payloads []any, meta map[string]string) (_ []string, _ []string, buildErr error) {
	defer func() {
		if r := recover(); r != nil {
			buildErr = fmt.Errorf("PANIC: %v", r)
		}
	}()
	lc := &logCapture{}
	b := service.NewStreamBuilder()
	b.SetLogger(slog.New(lc.handler()))
	producer, err := b.AddProducerFunc()
	if err != nil {
		return nil, lc.snapshot(), err
	}
	if err := b.AddProcessorYAML(yaml); err != nil {
		return nil, lc.snapshot(), err
	}
	var got []string
	if err := b.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		got = append(got, renderMessage(m))
		return nil
	}); err != nil {
		return nil, lc.snapshot(), err
	}
	stream, err := b.Build()
	if err != nil {
		return nil, lc.snapshot(), err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan struct{})
	var runErr error
	go func() { runErr = stream.Run(ctx); close(done) }()
	for _, p := range payloads {
		m := service.NewMessage(nil)
		m.SetStructured(p)
		for k, v := range meta {
			m.MetaSetMut(k, v)
		}
		if err := producer(ctx, m); err != nil {
			<-done
			if runErr != nil {
				return got, lc.snapshot(), runErr
			}
			return got, lc.snapshot(), err
		}
	}
	time.Sleep(600 * time.Millisecond)
	cancel()
	<-done
	if runErr != nil && !errors.Is(runErr, context.Canceled) && !errors.Is(runErr, context.DeadlineExceeded) {
		return got, lc.snapshot(), runErr
	}
	return got, lc.snapshot(), nil
}

func report(t *testing.T, name string, yaml string, payloads []any) {
	t.Helper()
	reportMeta(t, name, yaml, payloads, nil)
}

// reportMeta is report with input metadata; see runMeta. The case runs as its
// own subtest, so a failure names the case and the others still run.
func reportMeta(t *testing.T, name string, yaml string, payloads []any, meta map[string]string) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		reportMetaBody(t, name, yaml, payloads, meta)
	})
}

func reportMetaBody(t *testing.T, name string, yaml string, payloads []any, meta map[string]string) {
	t.Helper()
	got, logs, err := runMeta(yaml, payloads, meta)
	// The log lines are sorted before joining: which pooled goroutine emits
	// which line first is timing, and an unordered join would make the probe
	// report a change that is not there. Sorting keeps the multiset — a line
	// emitted twice stays twice.
	sort.Strings(logs)
	// LOG gets a larger budget than OUT: a single plugin error log (script
	// code + message content) is longer than oneLine's 400 characters, and a
	// truncation that eats the drop reason would blunt exactly the surface
	// this section exists to gate on.
	logStr := oneLineMax(strings.Join(logs, " | "), 2000)
	if logStr == "" {
		logStr = "<none>"
	}
	if err != nil {
		check(t, name, fmt.Sprintf("CASE %-34s ERROR %s LOG %s", name, oneLine(err.Error()), logStr))
		return
	}
	// got is NOT sorted. The order messages leave the processor in is behavior
	// a consumer sees — a rung that reorders a fan-out would otherwise sort back
	// to the same line and pass. The log lines above are sorted because which
	// pooled goroutine writes first is timing; delivery order is not.
	check(t, name, fmt.Sprintf("CASE %-34s OUT   %s LOG %s", name, oneLine(strings.Join(got, " | ")), logStr))
}

func oneLine(s string) string { return oneLineMax(s, 400) }

// renderMessage turns one delivered message into the text a golden line
// carries. Both consumers use it, so a gap closed here is closed for every
// case rather than for half of them.
//
// Metadata is recorded as key=value, not as a bare key list. The keys alone
// would let a change to what `umh_topic` or `data_contract` SAYS past the
// gate while the key set stayed identical, and that value is the most
// user-visible thing tag_processor produces.
func renderMessage(m *service.Message) string {
	s, err := m.AsStructured()
	var part string
	if err != nil {
		bs, _ := m.AsBytes()
		part = "bytes:" + string(bs)
	} else {
		// tag_processor stamps time.Now() into payload.timestamp_ms when the
		// message carries no timestamp metadata. That value is wall-clock, not
		// behavior: two runs of the same build differ in every tagproc line
		// because of it. Pin it so the diff only shows real changes.
		if mm, ok := s.(map[string]any); ok {
			if _, has := mm["timestamp_ms"]; has {
				cp := make(map[string]any, len(mm))
				for k, v := range mm {
					cp[k] = v
				}
				cp["timestamp_ms"] = "<ts>"
				s = cp
			}
		}
		part = fmt.Sprintf("%v", s)
	}
	var pairs []string
	_ = m.MetaWalk(func(k, v string) error {
		pairs = append(pairs, k+"="+oneLineMax(v, 120))
		return nil
	})
	sort.Strings(pairs)
	return part + " meta=[" + strings.Join(pairs, ",") + "]"
}

// oneLineMax flattens s to one line and caps it. The marker carries how many
// bytes were cut, because a cap that just ends in "…" hides every change past
// the cut: the nodered/throw-logged LOG line is already most of its budget, and
// a rung that appends one more log line would leave the truncated text
// identical. The count moves even when the visible prefix does not.
func oneLineMax(s string, limit int) string {
	s = strings.ReplaceAll(s, "\n", "\\n")
	s = strings.ReplaceAll(s, "\t", " ")
	if len(s) > limit {
		s = fmt.Sprintf("%s…(+%d)", s[:limit], len(s)-limit)
	}
	return s
}

// counterSink records every counter the configured processor itself
// increments. The filter is structural, the same one logCapture uses: benthos
// derives the processor's metrics with the path label "root.pipeline.processors.0"
// (and an empty leading label), so only counters carrying that path are kept —
// plugin counters, not benthos plumbing. What survives that filter is rendered
// as name{userLabel}=count, the shape a dashboard keyed on the counter name and
// the drop reason reads.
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

// rendered returns the counters seen, sorted, as one line — or "" when none.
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

// runMetrics is run plus a metrics exporter wired into the stream, so a case
// can gate what a dashboard keyed on the plugin's counters would show. The
// exporter lives in its own service.Environment so the plain run() cases — and
// their baseline — are untouched by it.
func runMetrics(yaml string, payloads []any) (_ []string, _ []string, _ string, buildErr error) {
	defer func() {
		if r := recover(); r != nil {
			buildErr = fmt.Errorf("PANIC: %v", r)
		}
	}()
	lc := &logCapture{}
	sink := &counterSink{seen: map[string]int64{}}
	env := service.NewEnvironment()
	if err := env.RegisterMetricsExporter("probemetrics", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) {
			return sink, nil
		}); err != nil {
		return nil, lc.snapshot(), "", err
	}
	b := env.NewStreamBuilder()
	b.SetLogger(slog.New(lc.handler()))
	if err := b.SetMetricsYAML("probemetrics: {}"); err != nil {
		return nil, lc.snapshot(), "", err
	}
	producer, err := b.AddProducerFunc()
	if err != nil {
		return nil, lc.snapshot(), "", err
	}
	if err := b.AddProcessorYAML(yaml); err != nil {
		return nil, lc.snapshot(), "", err
	}
	var got []string
	if err := b.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		got = append(got, renderMessage(m))
		return nil
	}); err != nil {
		return nil, lc.snapshot(), "", err
	}
	stream, err := b.Build()
	if err != nil {
		return nil, lc.snapshot(), "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan struct{})
	var runErr error
	go func() { runErr = stream.Run(ctx); close(done) }()
	for _, p := range payloads {
		m := service.NewMessage(nil)
		m.SetStructured(p)
		if err := producer(ctx, m); err != nil {
			<-done
			if runErr != nil {
				return got, lc.snapshot(), sink.rendered(), runErr
			}
			return got, lc.snapshot(), sink.rendered(), err
		}
	}
	time.Sleep(600 * time.Millisecond)
	cancel()
	<-done
	if runErr != nil && !errors.Is(runErr, context.Canceled) && !errors.Is(runErr, context.DeadlineExceeded) {
		return got, lc.snapshot(), sink.rendered(), runErr
	}
	return got, lc.snapshot(), sink.rendered(), nil
}

// reportMetrics records a case whose OUT slot carries the processor's own
// counters — the surface a dashboard reads — beside the messages and logs.
// The CASE-line shape is the same as report's; only new case names use it.
func reportMetrics(t *testing.T, name string, yaml string, payloads []any) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		reportMetricsBody(t, name, yaml, payloads)
	})
}

func reportMetricsBody(t *testing.T, name string, yaml string, payloads []any) {
	t.Helper()
	got, logs, counters, err := runMetrics(yaml, payloads)
	sort.Strings(logs)
	logStr := oneLineMax(strings.Join(logs, " | "), 2000)
	if logStr == "" {
		logStr = "<none>"
	}
	if counters == "" {
		counters = "<none>"
	}
	if err != nil {
		check(t, name, fmt.Sprintf("CASE %-34s ERROR %s LOG %s", name, oneLine(err.Error()), logStr))
		return
	}
	// Not sorted; see reportMetaBody.
	out := strings.Join(got, " | ")
	if out != "" {
		out += " | "
	}
	check(t, name, fmt.Sprintf("CASE %-34s OUT   %scounters: %s LOG %s", name, out, counters, logStr))
}

func TestBehavior(t *testing.T) {
	// 1 — line and column a user sees for a throw on their first line.
	report(t, "nodered/line-of-user-line-1", `
nodered_js:
  code: |
    try { throw new Error("boom"); } catch (e) { msg.payload = String(e.stack); return msg; }
`, []any{1})

	report(t, "tagproc/defaults-line-of-line-1", `
tag_processor:
  defaults: |
    try { throw new Error("boom"); } catch (e) { msg.meta.loc = String(e.stack); }
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    msg.payload = msg.meta.loc;
    return msg;
`, []any{1})

	report(t, "tagproc/advanced-line-of-line-1", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return msg;
  advancedProcessing: |
    try { throw new Error("boom"); } catch (e) { msg.payload = String(e.stack); }
    return msg;
`, []any{1})

	// 2 — a stage whose last line is a // comment.
	report(t, "tagproc/defaults-ends-in-comment", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return msg;
  conditions:
    - if: msg.payload === 1 // trailing comment
      then: |
        msg.payload = "then-ok";
        return msg;
`, []any{1})

	// 2b — the same, with |- so YAML strips the trailing newline and the
	// closer really does land on the user's last line.
	report(t, "tagproc/defaults-comment-nonewline", `
tag_processor:
  defaults: |-
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return msg;
  advancedProcessing: |-
    msg.payload = "ok";
    return msg; // trailing comment
`, []any{1})

	// 3 — globalThis across runs.
	//
	// What is DETERMINISTIC here: the first run of a fresh processor starts
	// on a clean globalThis (the pool is empty when the stream starts, and
	// the payload-0 message is the first one processed), and a global set
	// during a run is visible for the rest of that run. Three messages, so
	// the pooled-reuse path is exercised too; later runs deliberately report
	// a view-independent payload.
	//
	// What CANNOT be probed deterministically: whether a later run SEES a
	// global left by an earlier one. The runtimes come from a sync.Pool, so
	// which later message lands on the used runtime is timing — two runs of
	// one build disagree, and "did ANY run see it" is no better, because
	// all-fresh is also possible. So a change to the reset that stops globals
	// reaching the next message would move no line here. That is the first
	// item of ENG-8467. Cross-stage sharing, which IS deterministic, is gated
	// by cases 4 and 5 below.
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

	// 4 — a global left by defaults, seen by advanced (same message).
	report(t, "tagproc/global-defaults-to-advanced", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    globalThis.crossStage = "set-in-defaults";
    return msg;
  advancedProcessing: |
    msg.payload = (typeof globalThis.crossStage === "undefined") ? "absent" : globalThis.crossStage;
    return msg;
`, []any{1})

	// 5 — a global left by defaults, seen by the condition if expression.
	report(t, "tagproc/global-defaults-to-if", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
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

	// 6 — msg left behind by one run must not reach the next.
	report(t, "nodered/msg-does-not-leak", `
nodered_js:
  code: |
    msg.payload = (typeof msg.payload === "undefined") ? "undef" : msg.payload;
    return msg;
`, []any{1, 2})

	// 7 — eval, and the environment a script can reach.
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    msg.payload = [typeof console, typeof cache, typeof protobuf, typeof setTimeout, typeof require, typeof Function].join(",");
    return msg;
`, []any{1})

	// 8 — drops and fan-out.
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return null;
`, []any{1})

	report(t, "tagproc/return-array-fans-out", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return [msg, msg];
`, []any{1})

	// 9 — an uncaught throw drops the message, and the stream keeps running.
	report(t, "nodered/throw-drops-then-continues", `
nodered_js:
  code: |
    if (msg.payload === 1) { throw new Error("boom"); }
    return msg;
`, []any{1, 2})

	report(t, "tagproc/throw-drops-then-continues", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    if (msg.payload === 1) { throw new Error("boom"); }
    return msg;
`, []any{1, 2})

	// 10 — a top-level return is what the wrap exists for.
	report(t, "nodered/top-level-return", `
nodered_js:
  code: |
    return {payload: "top-level"};
`, []any{1})

	// 11 — strict mode is on for the wrapped stages.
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return msg;
  conditions:
    - if: (function(){ try { sloppyFromIf = 1; return true; } catch (e) { return false; } })()
      then: |
        msg.payload = "if-was-sloppy";
        return msg;
`, []any{1})

	// 12 — a compile error must refuse to start, with the message a user reads.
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return msg;
  conditions:
    - if: "this is not javascript"
      then: |
        return msg;
`, []any{1})

	// 12b — two cases a UAT against the built binary found unwatched
	// (2026-12-03). Both are inherent to WrapScript's shape rather than
	// defects it introduced, and both are what a customer reads when their
	// script will not start or throws, so they are pinned here: a change to
	// either is a diff hunk, not a surprise.
	//
	// When the offending token is the wrapper's own closing brace rather
	// than anything the user typed, the position goja reports belongs to the
	// wrapped program, not to their file: here a one-line script is faulted
	// at line 6. The wrapper's shape decides how far off that is, so the
	// golden is where a change to it shows up.
	report(t, "nodered/compile-error-at-end", `
nodered_js:
  code: |
    msg.payload = 1 +
`, []any{1})

	// A throw inside a condition's `then` logs no code at all: the plugin
	// maps only defaults and advancedProcessing back to their original
	// source, so `then` falls through to a placeholder. Compare
	// tagproc/throw-logged, where the user's own source is in the Code:
	// block.
	report(t, "tagproc/then-throw-logged", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return msg;
  conditions:
    - if: msg.payload === 1
      then: |
        console.log("before-throw");
        throw new Error("boom");
`, []any{1})

	// 13b — cache carries a value from one tag_processor stage to the next,
	// and on to the next message. This is the supported way to do it: `msg`
	// carries within a message, `cache` carries across stages and across
	// messages, and a JavaScript global carries neither reliably (see the
	// global cases above, and docs/processing/tag-processor.md). Unlike those,
	// this one does not depend on which pooled runtime a stage draws, so it
	// gates the path we actually promise.
	//
	// The value is written whole and never read-modify-written. `cache` has
	// no atomic increment, and at the default pipeline concurrency two
	// messages can read the same value before either writes, so a counter
	// loses and duplicates counts. It would still pass here, where the probe
	// feeds two messages through one thread, which is exactly why this case
	// does not pin that shape.
	report(t, "tagproc/cache-across-stages", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    cache.set("contract", msg.meta.data_contract);
    return msg;
  advancedProcessing: |
    msg.payload = cache.exists("contract") ? cache.get("contract") : "absent";
    return msg;
`, []any{1, 1})

	// 13 — the cache survives across messages. Written whole rather than
	// incremented, for the reason given on tagproc/cache-across-stages.
	report(t, "nodered/cache-across-messages", `
nodered_js:
  code: |
    msg.payload = cache.exists("seen") ? "again" : "first";
    cache.set("seen", "yes");
    return msg;
`, []any{1, 1, 1})

	// 14 — the console binding: what a script logs, at which level, with the
	// object formatting a user sees. Each level is its own case so a diff
	// shows precisely which one moved.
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    console.log("log:", 1, {a: 1});
    return msg;
`, []any{1})

	report(t, "tagproc/console-warn", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    console.warn("warn:", "w");
    return msg;
`, []any{1})

	report(t, "tagproc/console-error", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    console.error("error:", "e");
    return msg;
`, []any{1})

	// 15 — an uncaught throw must land in the plugin's own error and drop
	// logs, not only in the payload the surviving messages carry. Cases 1
	// and 9 throw too, but they catch / mix the throw with other
	// behavior; these two exist so the log surface has a case of its own.
	report(t, "nodered/throw-logged", `
nodered_js:
  code: |
    console.log("before-throw");
    throw new Error("boom");
`, []any{1})

	report(t, "tagproc/throw-logged", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    console.log("before-throw");
    throw new Error("boom");
`, []any{1})

	// 16 — a script returning an object with no payload key (see
	// contract_probe_reference.go.txt, case 1): the message must survive,
	// with its metadata, and an empty payload — not vanish silently.
	report(t, "nodered/return-no-payload-key", `
nodered_js:
  code: |
    return {meta: {a: "1"}};
`, []any{1})

	report(t, "tagproc/return-no-payload-key", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return {meta: msg.meta};
`, []any{1})

	// 17 — an array with one malformed element. ENG-8373 changed both plugins
	// here: before, a bad element destroyed its siblings (nodered_js for both
	// kinds, tag_processor for a non-object element); now only the element is
	// dropped. A script fanning one API response into five UNS messages must
	// not lose all five because the third was wrong. Two kinds per plugin,
	// because the two kinds took different code paths — and a regression could
	// bring back only one of them. The LOG side of each case gates the drop
	// reason a user's dashboard reads (bad_array_element / bad_return).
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
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return [{payload: {ok: 1}, meta: msg.meta}, {payload: {ok: 2}, meta: "not-an-object"}];
`, []any{1})

	report(t, "tagproc/array-bad-object-element", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return [{payload: {ok: 1}, meta: msg.meta}, 42];
`, []any{1})

	// 18 — an array whose every element is malformed. The visible half is the
	// counters: before ENG-8373 the whole array was one drop
	// (messages_dropped{bad_array_element}=1) and the deliberate counter
	// stayed quiet; after, each element is counted on its own (=2) and — the
	// double-count guard the fix added — the empty result must NOT also count
	// as deliberate, which would claim the user meant the drop. Counters, not
	// logs, gate the deliberate half: a deliberate drop writes no log line.
	// The input has a fixed number of elements, so the counts are fixed.
	reportMetrics(t, "nodered/array-all-bad-elements", `
nodered_js:
  code: |
    return [42, 43];
`, []any{1})

	reportMetrics(t, "tagproc/array-all-bad-elements", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return [42, 43];
`, []any{1})

	// 19 — the counters a stream run bumps, so the gate covers what a
	// dashboard sees and not only messages and logs. One message through a
	// one-stage config, so the runtime pool is drawn on exactly once and the
	// vm_pool counters are deterministic: the first (and only) draw is a miss,
	// never a hit. ENG-8281 removed vm_pool_hits and vm_pool_misses from both
	// plugins; a case without metrics cannot see that.
	reportMetrics(t, "nodered/metrics-vm-pool", `
nodered_js:
  code: |
    msg.payload = "ok";
    return msg;
`, []any{1})

	reportMetrics(t, "tagproc/metrics-vm-pool", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    msg.payload = "ok";
    return msg;
`, []any{1})

	// 20 — a script that poisons its own runtime, and what the next stage
	// does about it. Object.defineProperty makes console read-only, the
	// pooled runtime goes back in that state (clearVMState resets only msg),
	// and the very next stage of the SAME message fails the bind. The drop
	// is js_throw, like any other script fault, and the WARN names the
	// failing stage but not its code, because an earlier stage caused it.
	// Both stages of one message, so which pooled runtime the message lands
	// on is not in play here — the same put/get adjacency cases 4 and 5 rely
	// on. nodered_js has only one stage per processor, so its equivalent
	// (poison survives only across messages, through the pool) is timing and
	// cannot be probed deterministically — see case 3.
	report(t, "tagproc/poison-advanced-bind", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    Object.defineProperty(globalThis, "console", {value: 1, writable: false, configurable: false});
    return msg;
  advancedProcessing: |
    msg.payload = "advanced-ran";
    return msg;
`, []any{1})

	report(t, "tagproc/poison-if-bind", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    Object.defineProperty(globalThis, "console", {value: 1, writable: false, configurable: false});
    return msg;
  conditions:
    - if: msg.payload === 1
      then: |
        msg.payload = "then-ran";
        return msg;
`, []any{1})

	// A console accessor whose setter makes msg read-only. The next stage's
	// bind calls that setter after msg is already bound, so msg stays bound
	// to this message and the stage runs. Binding msg a second time would
	// fail here and drop the message under the wrong reason.
	report(t, "tagproc/poison-msg-via-console-setter", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    Object.defineProperty(globalThis, "console", {configurable: true, get() { return {}; },
      set(v) { Object.defineProperty(globalThis, "msg", {writable: false}); }});
    return msg;
  advancedProcessing: |
    msg.payload = "advanced-ran";
    return msg;
`, []any{1})

	// 21 — a script that returns nothing drops the message, silently. Both
	// plugins agree today and ENG-8128 keeps it, so this case pins the answer
	// for the refactor rather than gating a change in the stack. Case 8 pins
	// `return null`; a script with no return statement at all is the value a
	// user who forgot the return actually writes.
	report(t, "nodered/returns-nothing-drops", `
nodered_js:
  code: |
    msg.payload = "set-but-never-returned";
`, []any{1})

	report(t, "tagproc/returns-nothing-drops", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    msg.payload = "set-but-never-returned";
`, []any{1})

	// 22 — tag_processor's own metadata: _initialMetadata and _incomingKeys
	// are stamped onto the message before a script runs, so the script sees
	// them in msg.meta and they leave on the wire. ENG-8350 covers both
	// halves; both are user-visible and neither had a case. The incoming key
	// is needed, or _incomingKeys travels empty and is indistinguishable from
	// absent in the meta list.
	reportMeta(t, "tagproc/script-sees-own-metadata", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    msg.payload = Object.keys(msg.meta).sort().join(",");
    return msg;
`, []any{1}, map[string]string{"source": "upstream"})
}

// TestBehaviorStageAdjacency gates which of tag_processor's four stages can
// see each other's JavaScript globals through the runtime pool — the surface
// the separation's second half (moving tag_processor onto pkg/jsruntime)
// changed while all 55 cases above stayed byte-identical across it, which is
// why these exist: the gate was blind to the change that mattered, twice.
// The function name keeps the gate's -run TestBehavior matching it, and it
// sits in its own function so the determinism loops below can run it alone —
// run()'s 600 ms settle makes a full 55-case pass too slow to repeat 50+20
// times per tree.
func TestBehaviorStageAdjacency(t *testing.T) {
	// 23 — a global set by the condition `if` expression, read by the `then`
	// stage of the same message. Before the move,
	// processConditionForMessageWithProgram drew one runtime and held it for
	// the whole condition: the `if` ran on it and — because the pool was empty
	// for exactly that window — the `then` drew a fresh runtime and the global
	// was absent. The move's RunBool acquires and releases around the `if`, so
	// the `then` draws that same runtime back from the LIFO pool and the global
	// carries. Both sides are deterministic in the pool-adjacency sense:
	// "absent" before is by construction (the `if`'s runtime is held while
	// the `then` runs, so no pool state, GC included, can hand it over), and
	// "carries" after needs one put/get adjacency — the same class as cases 4
	// and 5. Measured 2026-12-01 on this tree: 50/50 carries at default GOGC
	// and 50/50 at GOGC=1; on the pre-move tree, 50/50 absent at default GOGC
	// and 50/50 absent at GOGC=1. The payload names both stages, so the line
	// reads without the case's source.
	report(t, "tagproc/global-if-to-then", `
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";
    return msg;
  conditions:
    - if: '(globalThis.fromIf = "if", true)'
      then: |
        msg.payload = (typeof globalThis.fromIf === "undefined") ? "then-global-absent" : "then-saw-if-global";
        return msg;
`, []any{1})

	// NOT gated: defaults -> then. The carry is real — it flipped with the same
	// move — but it needs TWO chained pool adjacencies to survive, so it flaps
	// once the collector is squeezed, and a case that passes on a re-run teaches
	// everyone to re-run the gate. The if→then case above needs one adjacency
	// and carries the gating load for the move on its own. Tracked in ENG-8467
	// with the measurement; defaults -> if needs no case, because case 5 pins it
	// and it does not change across the move.
}
