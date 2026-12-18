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

// Package cursor_plugin provides the cursor input: query-based capture for any
// source that a list of processors can ask for "the rows past X".
package cursor_plugin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
	"github.com/redpanda-data/benthos/v4/public/service"
	"gopkg.in/yaml.v3"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
)

const (
	fieldRead       = "read"
	fieldAdvance    = "advance"
	fieldInitial    = "initial"
	fieldInterval   = "interval"
	fieldTimeout    = "timeout"
	fieldCursorPath = "cursor_path"

	// minInterval is the shortest interval accepted: a shorter one would query
	// a source without new rows almost without a pause.
	minInterval = 100 * time.Millisecond

	// cursorMetaKey is the metadata key that carries the saved cursor into read.
	cursorMetaKey = "cursor"
)

var (
	component = errclass.NewComponent("cursor")

	// kindPollFailed: read failed or timed out, returned a message with an
	// error, or advance failed. The source or the configuration has to change.
	kindPollFailed = component.UserKind("poll_failed")
	// kindCursorNotSaved: writing cursor_path failed, e.g. a full disk.
	kindCursorNotSaved = component.UserKind("cursor_not_saved")
	// kindBatchRejected: the output rejected a batch, so its rows are read again.
	kindBatchRejected = component.UserKind("batch_rejected")

	classifier = component.Classifier()
)

// ConfigSpec is the configuration of the cursor input.
var ConfigSpec = service.NewConfigSpec().
	Beta().
	Categories("Services").
	Summary("Polls any source that can answer \"what is new since the cursor?\" and saves the cursor only after the output acknowledges the rows. Created & maintained by the United Manufacturing Hub. About us: www.umh.app").
	Description(`The cursor input runs the processors in `+"`read`"+` on one empty message that carries the saved cursor in the metadata field `+"`cursor`"+`. Every message that `+"`read`"+` returns is emitted as one batch. `+"`advance`"+` maps the last message of the batch to the next cursor. The next cursor is written to `+"`cursor_path`"+` only after the output acknowledges the batch, so a restart never skips rows and a clean restart sends nothing again.

Only one batch is in flight at a time. A rejected batch is sent again until the output acknowledges it; `+"`read`"+` does not run again in the meantime.

A poll that returns no rows does not change the cursor. The input then waits `+"`interval`"+` before the next poll.`).
	Fields(
		service.NewProcessorListField(fieldRead).
			Description("Processors that fetch the rows past the cursor, which they read from `@cursor`, for example `sql_raw`, `http` or a `mapping`. Each returned message becomes one message of the batch. They must return rows oldest first and at most one page of rows per poll."),
		service.NewBloblangField(fieldAdvance).
			Description("Bloblang that maps the last message of a batch to the next cursor. The result must be a number, a string, or an array or object of them.").
			Examples("root = this.id", "root = @next_offset", `root = {"ts": this.ts, "id": this.id}`),
		service.NewStringField(fieldInitial).
			Description("The cursor before the first poll, as JSON, such as `0` for an id or the byte offset of a file. It applies only while no cursor is saved. Required: a query such as `WHERE id > $1` matches no row with a `null` cursor.").
			Examples("0", `"2026-01-01T00:00:00Z"`, `{"ts": "2026-01-01T00:00:00Z", "id": 0}`),
		service.NewDurationField(fieldInterval).
			Description("How long to wait after a poll that returned no rows or failed. At least `100ms`.").
			Default("5s").
			Examples("5s"),
		service.NewDurationField(fieldTimeout).
			Description("The longest `read` may run before the poll counts as failed.").
			Default("1m").
			Examples("1m").
			Advanced(),
		service.NewStringField(fieldCursorPath).
			Description("The file the cursor is saved in, as JSON. Leave it empty to save the cursor under `/data/cursors/`, in a file named after a hash of `read`, `advance` and `initial`: a flow keeps its cursor when it is renamed, and starts again from `initial` when one of those three changes. Set it only to keep the cursor somewhere else; it must be on a volume that survives restarts, and no two flows may share it.").
			Default("").
			Examples("/data/cursors/orders.json").
			Advanced(),
	)

func init() {
	err := service.RegisterBatchInput("cursor", ConfigSpec,
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			in, err := newCursorInput(conf, mgr)
			if err != nil {
				return nil, err
			}
			return service.AutoRetryNacksBatched(in), nil
		})
	if err != nil {
		panic(err)
	}
}

type cursorInput struct {
	read       []*service.OwnedProcessor
	advance    *bloblang.Executor
	initial    any
	interval   time.Duration
	timeout    time.Duration
	cursorPath string
	log        *errclass.Logger

	mu     sync.Mutex
	cursor any
	// inFlight is closed when the batch in flight is acknowledged or rejected,
	// and nil when no batch is in flight.
	inFlight chan struct{}

	closeOnce sync.Once
	closed    chan struct{}
}

func newCursorInput(conf *service.ParsedConfig, mgr *service.Resources) (*cursorInput, error) {
	read, err := conf.FieldProcessorList(fieldRead)
	if err != nil {
		return nil, err
	}
	if len(read) == 0 {
		return nil, fmt.Errorf("%s must list at least one processor", fieldRead)
	}
	advance, err := conf.FieldBloblang(fieldAdvance)
	if err != nil {
		return nil, err
	}
	initialJSON, err := conf.FieldString(fieldInitial)
	if err != nil {
		return nil, err
	}
	initial, err := decodeCursor([]byte(initialJSON))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", fieldInitial, err)
	}
	interval, err := conf.FieldDuration(fieldInterval)
	if err != nil {
		return nil, err
	}
	if interval < minInterval {
		return nil, fmt.Errorf("%s must be at least %s, so that a source without new rows is not queried without a pause", fieldInterval, minInterval)
	}
	timeout, err := conf.FieldDuration(fieldTimeout)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("%s must be greater than zero", fieldTimeout)
	}
	cursorPath, err := conf.FieldString(fieldCursorPath)
	if err != nil {
		return nil, err
	}
	if cursorPath == "" {
		if cursorPath, err = defaultCursorPath(conf); err != nil {
			return nil, err
		}
	}

	return &cursorInput{
		read:       read,
		advance:    advance,
		initial:    initial,
		interval:   interval,
		timeout:    timeout,
		cursorPath: cursorPath,
		log:        errclass.NewLogger(mgr, classifier),
		closed:     make(chan struct{}),
	}, nil
}

// Connect loads the saved cursor, or takes initial when no file exists.
func (c *cursorInput) Connect(context.Context) error {
	data, err := os.ReadFile(c.cursorPath)
	if errors.Is(err, os.ErrNotExist) {
		c.mu.Lock()
		c.cursor = c.initial
		c.mu.Unlock()
		c.log.Infof("No cursor saved in %s, starting from initial %s", c.cursorPath, mustJSON(c.initial))
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading cursor from %s: %w", c.cursorPath, err)
	}
	cursor, err := decodeCursor(data)
	if err != nil {
		return fmt.Errorf("parsing cursor in %s: %w", c.cursorPath, err)
	}
	c.mu.Lock()
	c.cursor = cursor
	c.mu.Unlock()
	c.log.Infof("Continuing from cursor %s saved in %s", mustJSON(cursor), c.cursorPath)
	return nil
}

// ReadBatch waits until the previous batch is acknowledged, then polls until
// read returns rows.
func (c *cursorInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	if err := c.waitForAck(ctx); err != nil {
		return nil, nil, err
	}

	for {
		c.mu.Lock()
		cursor := c.cursor
		c.mu.Unlock()

		batch, next, err := c.poll(ctx, cursor)
		switch {
		case err != nil && ctx.Err() != nil:
			return nil, nil, ctx.Err()
		case err != nil:
			c.log.Error(kindPollFailed.Errorf("poll at cursor %s: %w", mustJSON(cursor), err))
		case len(batch) > 0:
			return batch, c.track(next), nil
		}

		if err := c.sleep(ctx, c.interval); err != nil {
			return nil, nil, err
		}
	}
}

// poll runs read with the cursor and maps the last returned message to the
// next cursor. The next cursor is returned as it will read back from the file.
func (c *cursorInput) poll(ctx context.Context, cursor any) (service.MessageBatch, any, error) {
	readCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	msg := service.NewMessage(nil)
	msg.MetaSetMut(cursorMetaKey, cursor)

	results, err := service.ExecuteProcessors(readCtx, c.read, service.MessageBatch{msg})
	if err != nil {
		if errors.Is(readCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
			return nil, nil, fmt.Errorf("read: no result within %s", c.timeout)
		}
		return nil, nil, fmt.Errorf("read: %w", err)
	}

	var batch service.MessageBatch
	for _, b := range results {
		batch = append(batch, b...)
	}
	if len(batch) == 0 {
		return nil, nil, nil
	}
	for i, m := range batch {
		if mErr := m.GetError(); mErr != nil {
			return nil, nil, fmt.Errorf("read: message %d of %d: %w", i+1, len(batch), mErr)
		}
	}

	// BloblangQuery, unlike BloblangQueryValue, lets advance read metadata
	// such as @next_offset.
	res, err := batch[len(batch)-1].BloblangQuery(c.advance)
	if err != nil {
		return nil, nil, fmt.Errorf("advance: %w", err)
	}
	if res == nil {
		return nil, nil, errors.New("advance: deleted the message")
	}
	var value any
	if res.HasStructured() {
		if value, err = res.AsStructured(); err != nil {
			return nil, nil, fmt.Errorf("advance: %w", err)
		}
	} else {
		// A mapping that returns a string stores it as raw bytes. Keep it as
		// that string: parsing it as JSON would fail for a timestamp or a key
		// and round a long number.
		raw, bErr := res.AsBytes()
		if bErr != nil {
			return nil, nil, fmt.Errorf("advance: %w", bErr)
		}
		if !utf8.Valid(raw) {
			return nil, nil, errors.New("advance: returned bytes that are not text; encode them, for example with .encode(\"hex\")")
		}
		value = string(raw)
	}
	if value == nil {
		return nil, nil, errors.New("advance: returned null")
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, nil, fmt.Errorf("advance: result is not JSON: %w", err)
	}
	next, err := decodeCursor(data)
	if err != nil {
		return nil, nil, fmt.Errorf("advance: %w", err)
	}
	return batch, next, nil
}

// track marks a batch as in flight and returns its acknowledgement function,
// which saves next when the output acknowledges the batch.
func (c *cursorInput) track(next any) service.AckFunc {
	done := make(chan struct{})
	c.mu.Lock()
	c.inFlight = done
	c.mu.Unlock()

	var once sync.Once
	return func(_ context.Context, err error) error {
		var saveErr error
		once.Do(func() {
			defer close(done)
			if err != nil {
				// The retry wrapper sends a rejected batch again itself and
				// only reports success here. Any other rejection leaves the
				// cursor as it is, so the rows are read again.
				c.log.Warn(kindBatchRejected.Errorf("batch rejected, cursor stays at %s: %w", c.currentJSON(), err))
				return
			}
			c.mu.Lock()
			c.cursor = next
			c.mu.Unlock()
			if saveErr = writeCursor(c.cursorPath, next); saveErr != nil {
				c.log.Error(kindCursorNotSaved.Errorf("save cursor %s to %s: %w", mustJSON(next), c.cursorPath, saveErr))
			}
		})
		return saveErr
	}
}

func (c *cursorInput) waitForAck(ctx context.Context) error {
	c.mu.Lock()
	inFlight := c.inFlight
	c.mu.Unlock()
	if inFlight == nil {
		return nil
	}
	select {
	case <-inFlight:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closed:
		return service.ErrEndOfInput
	}
}

func (c *cursorInput) sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closed:
		return service.ErrEndOfInput
	}
}

func (c *cursorInput) currentJSON() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return mustJSON(c.cursor)
}

func (c *cursorInput) Close(ctx context.Context) error {
	c.closeOnce.Do(func() { close(c.closed) })
	var errs []error
	for _, p := range c.read {
		if err := p.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// defaultCursorDir is where the cursor is saved when cursor_path is empty.
// It is /data/cursors because /data is the volume umh-core keeps across
// restarts. A variable so that tests can point it elsewhere.
var defaultCursorDir = "/data/cursors"

// defaultCursorPath names the cursor file after a hash of read, advance and
// initial: the fields that decide what the cursor means. A renamed flow keeps
// its file; a flow whose query or cursor changes gets a new one and starts
// from initial, instead of applying an old cursor to a new query.
func defaultCursorPath(conf *service.ParsedConfig) (string, error) {
	read, err := conf.FieldAny(fieldRead)
	if err != nil {
		return "", err
	}
	// FieldAny returns the processors as raw YAML nodes, which carry the
	// line, column, comments and quoting style of the configuration. Hash
	// their values only, so that a line added above read, a comment or another
	// key order keeps the file.
	if read, err = plainYAML(read); err != nil {
		return "", fmt.Errorf("hashing the configuration for the cursor file name: %w", err)
	}
	advance, err := conf.FieldString(fieldAdvance)
	if err != nil {
		return "", err
	}
	initialJSON, err := conf.FieldString(fieldInitial)
	if err != nil {
		return "", err
	}
	// Hash the parsed value of initial, so that the same JSON written with
	// other spacing keeps the file.
	initial, err := decodeCursor([]byte(initialJSON))
	if err != nil {
		return "", fmt.Errorf("%s: %w", fieldInitial, err)
	}
	// json.Marshal sorts map keys at every level, so equal values always give
	// the same hash.
	data, err := json.Marshal(map[string]any{fieldRead: read, fieldAdvance: advance, fieldInitial: initial})
	if err != nil {
		return "", fmt.Errorf("hashing the configuration for the cursor file name: %w", err)
	}
	sum := sha256.Sum256(data)
	return filepath.Join(defaultCursorDir, "cursor-"+hex.EncodeToString(sum[:8])+".json"), nil
}

// plainYAML replaces every YAML node in v by the plain values it holds.
func plainYAML(v any) (any, error) {
	switch t := v.(type) {
	case *yaml.Node:
		var out any
		if err := t.Decode(&out); err != nil {
			return nil, err
		}
		return out, nil
	case []any:
		res := make([]any, len(t))
		for i, e := range t {
			p, err := plainYAML(e)
			if err != nil {
				return nil, err
			}
			res[i] = p
		}
		return res, nil
	case map[string]any:
		res := make(map[string]any, len(t))
		for k, e := range t {
			p, err := plainYAML(e)
			if err != nil {
				return nil, err
			}
			res[k] = p
		}
		return res, nil
	default:
		return v, nil
	}
}

// writeCursor writes the cursor to a temp file next to path and renames it
// over path, so a reader sees either the old or the new cursor.
func writeCursor(path string, cursor any) error {
	data, err := json.Marshal(cursor)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err = os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

// decodeCursor parses a cursor from JSON. Integers are kept as int64, so an id
// above 2^53 reaches read unchanged, before and after a restart.
func decodeCursor(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, errors.New("unexpected data after the JSON value")
	}
	return convertNumbers(v), nil
}

func convertNumbers(v any) any {
	switch t := v.(type) {
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i
		}
		f, _ := t.Float64()
		return f
	case map[string]any:
		for k, e := range t {
			t[k] = convertNumbers(e)
		}
		return t
	case []any:
		for i, e := range t {
			t[i] = convertNumbers(e)
		}
		return t
	default:
		return v
	}
}

func mustJSON(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(data)
}
