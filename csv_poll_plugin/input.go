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

// Package csv_poll_plugin provides the csv_poll input: the new rows of CSV
// files that another program, such as an ERP, appends to or adds over time.
//
// The input works in rounds. A round expands paths, then reads every file with
// new bytes up to the size it had when the round started. Each file has a
// cursor: the byte offset of its first row that was not sent yet. It moves
// only after the output accepted the rows before it.
package csv_poll_plugin

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/bmatcuk/doublestar/v4"
	"github.com/redpanda-data/benthos/v4/public/service"
	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/charmap"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
)

const (
	minPollInterval = 100 * time.Millisecond
	// secondLook is how soon a file that does not fit its cursor is checked
	// again.
	secondLook = time.Second
	// maxRowSize is how much one read takes from a file, and so also the
	// longest row. A longer one is a bad row.
	maxRowSize = 1 << 20
	// startSize and beforeSize are how much of a file's start, and of the
	// content before the last row that was read, tells whether it is still the
	// same file.
	startSize  = 1 << 10
	beforeSize = 4 << 10
	// maxBadRowLogs is how many bad rows of one read get their own log line.
	maxBadRowLogs = 5
	// maxStartLogs is how many files of one round are logged when they are
	// first seen. A folder can hold thousands of old exports.
	maxStartLogs = 20
	// reportInterval is how often a lasting problem is logged again. umh-core
	// takes the health of a flow from the log lines of the last 10 minutes.
	reportInterval = 5 * time.Minute
	// maxReports is how many different problems are logged in that time.
	maxReports = 100

	readFromStart = "read_from_start"
	skipToEnd     = "skip_to_end"
	stop          = "stop"
	skip          = "skip"
)

var (
	component = errclass.NewComponent("csv_poll")

	kindFileUnreadable = component.UserKind("file_unreadable")
	kindBadFormat      = component.UserKind("bad_format")
	kindNotUTF8        = component.UserKind("not_utf8")
	kindBadRow         = component.UserKind("bad_row")
	kindRowIncomplete  = component.UserKind("row_incomplete")
	kindColumnsChanged = component.UserKind("columns_changed")
	kindFileReplaced   = component.UserKind("file_replaced")
	kindBatchRejected  = component.UserKind("batch_rejected")
	kindCursorFailed   = component.UserKind("cursor_failed")
	kindCursorShared   = component.UserKind("cursor_shared")

	classifier = component.Classifier()

	// cursorDir is on the volume that umh-core keeps across restarts. This and
	// the next two are variables so that tests can change them.
	cursorDir = "/data/cursors"
	// openQuoteWait is how long a quote may stay open if last_row_wait is 0s.
	openQuoteWait = 30 * time.Second
	// rewriteWait is how long a program may take to write a file again. After
	// that, a file that is shorter than before counts as replaced.
	rewriteWait = 5 * time.Minute

	cursorKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

	// encodings maps the values of the encoding field. UTF-8 needs no decoder.
	encodings = map[string]encoding.Encoding{
		"utf-8":        nil,
		"windows-1252": charmap.Windows1252,
		"iso-8859-1":   charmap.ISO8859_1,
		"iso-8859-15":  charmap.ISO8859_15,
	}
)

// ConfigSpec is the configuration of the csv_poll input. Fields that Redpanda
// Connect's csv and jira inputs also have mean the same here.
var ConfigSpec = service.NewConfigSpec().
	Beta().
	Categories("Local").
	Summary("Sends the new rows of CSV files that another program appends to or adds over time, and remembers its position in every file. Created & maintained by the United Manufacturing Hub. About us: www.umh.app").
	Description(`Each row becomes one message: an object with the column names of the header row as keys, or an array when `+"`parse_header_row` is `false`"+`. All values are strings, exactly as they are in the file. Convert numbers and local times in the pipeline.

A row is sent once its line is complete. A last row without a line break is sent after `+"`last_row_wait`"+`, and once more in full if its line goes on later. A program may also write a whole file again: as long as the rows that were read stay the same, only the rows after them are sent.

The position in a file moves only after the output accepted the rows, so a restart skips nothing and sends at most one batch again. It also means that a row which the output refuses holds up all files of the input. Drop such rows in the pipeline: `+"`nodered_js` does so when its code fails, a `mapping` needs a `catch`"+` after it.

Every message has the metadata fields `+"`path`, `header`, `mod_time`, `mod_time_unix`, `line` and `offset`"+`.`).
	Fields(
		service.NewStringListField("paths").
			Description("The CSV files to read. Globs are supported, including `**`, and are expanded on every poll, so new files are picked up without a restart. For a log that is rotated, also match the name that the old file gets, otherwise its last rows are lost. All files must have the same kind of rows: use a second input for files with other columns or another topic.").
			Examples([]string{"/data/erp/orders.csv"}, []string{"/data/erp/orders.csv", "/data/erp/export/orders-*.csv"}),
		service.NewBoolField("parse_header_row").
			Description("Whether the first row of each file holds the column names. If `false`, each row is sent as an array of values, which also works for files with other lines above the header row.").
			Default(true).
			Examples(true, false),
		service.NewStringField("delimiter").
			Description("The character between two values. German Excel exports use `;`.").
			Default(",").
			Examples(",", ";", "\t"),
		service.NewStringEnumField("encoding", slices.Sorted(maps.Keys(encodings))...).
			Description("The character encoding of the files. Set `windows-1252` if umlauts arrive garbled.").
			Default("utf-8").
			Examples("utf-8", "windows-1252", "iso-8859-1", "iso-8859-15"),
		service.NewDurationField("poll_interval").
			Description("How long to wait before looking for new rows again, once all files are read. At least `100ms`.").
			Default("5s").
			Examples("5s"),
		service.NewStringAnnotatedEnumField("on_bad_row", map[string]string{
			skip: "Log and count the row, and go on with the next one.",
			stop: "Log an error and do not read the file any further until the row is fixed.",
		}).
			Description("What to do with a row that cannot be parsed, for example because of a stray quote or a missing value.").
			Default(skip).
			Examples(skip, stop),
		service.NewDurationField("last_row_wait").
			Description("Send a last row without a line break once it has not changed for this long, because many exports leave out the last line break. `0s` waits for the line break: use it for programs that write in blocks, because a block can end in the middle of a value. Use a short time for a small file that is overwritten often. A row with a quote that is never closed is given up after the same time, or 30s for `0s`.").
			Default("30s").
			Examples("30s", "0s"),
		service.NewBoolField("lazy_quotes").
			Description("Allow a quote in a value without quotes, and a quote that is not doubled in a value with quotes.").
			Default(false).
			Examples(true, false),
		service.NewObjectField("cursor",
			service.NewStringAnnotatedEnumField("on_replaced", map[string]string{
				readFromStart: "Read the new content from the start.",
				skipToEnd:     "Send only rows that are added from now on.",
				stop:          "Log an error and do not read the file any further.",
			}).
				Description("What to do when a file was replaced, truncated or edited above the last row that was read. A file that was only renamed is recognized if `paths` matches both names.").
				Default(readFromStart).
				Examples(readFromStart, skipToEnd, stop),
			service.NewStringField("key").
				Description("Prefix of the saved cursors. Two flows that read the same file need different keys, otherwise each gets only some of the rows. With a new key, all files are read from the start.").
				Default("csv_poll").
				Examples("csv_poll").
				Advanced(),
			service.NewStringField("cache").
				Description("A `cache_resources` entry to save the cursors in. If empty, they are files in `/data/cursors`.").
				Default("").
				Advanced(),
		).Description("How the position in each file is kept."),
		service.NewIntField("batch_count").
			Description("The most rows in one batch. Only one batch is in flight at a time.").
			Default(1000).
			Examples(1000).
			Advanced(),
		service.NewAutoRetryNacksToggleField().Advanced(),
	)

func init() {
	err := service.RegisterBatchInput("csv_poll", ConfigSpec,
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			in, err := newCSVPoll(conf, mgr)
			if err != nil {
				return nil, err
			}
			return service.AutoRetryNacksBatchedToggled(conf, in)
		})
	if err != nil {
		panic(err)
	}
}

// position is a place in a file. The line is for the logs.
type position struct {
	Offset int64 `json:"offset"`
	Line   int64 `json:"line"`
}

// cursor is how far one file was read, as it is saved, with what tells whether
// the file still has the content that was read.
type cursor struct {
	Path string `json:"path"`
	// position is that of the first row that was not read yet.
	position
	// LastRow is the position of the last row that was read. If that row
	// changes, the file is read again from there: it was not complete, or it is
	// a total that moves down with every new row.
	LastRow position `json:"last_row"`
	// Start has the first bytes of the file. Before and Row are hashes of the
	// content before the last row and of the row itself.
	Start  []byte `json:"start"`
	Before string `json:"before"`
	Row    string `json:"row"`
	// Size and ModTime are the file's when it last fitted the cursor.
	Size    int64     `json:"size"`
	ModTime time.Time `json:"mod_time"`

	// The fields below are not saved.
	info        os.FileInfo // the file when it last fitted the cursor
	misfitSince time.Time   // zero as long as the file fits
	idle        bool        // whether there is nothing to read until the file changes
	// part is the offset and length of the incomplete row at the end of the
	// file, and partSince when it was first seen like that.
	part      [2]int64
	partSince time.Time
}

// newCursor returns the cursor of a file that was not read yet.
func newCursor(path string) *cursor {
	start := position{Line: 1}
	return &cursor{Path: path, position: start, LastRow: start}
}

// turn is the part of a round that reads one file, up to the size it had when
// the round started, so that a file that keeps growing cannot hold up others.
type turn struct {
	path  string
	limit int64
}

type csvPoll struct {
	paths        []string
	parseHeader  bool
	comma        rune
	lazyQuotes   bool
	decoder      *encoding.Decoder // nil for UTF-8
	batchCount   int
	pollInterval time.Duration
	lastRowWait  time.Duration
	onBadRow     string
	onReplaced   string
	cursorKey    string
	cache        string // empty: cursors are files in cursorDir

	mgr     *service.Resources
	log     *errclass.Logger
	badRows *service.MetricCounter

	// The fields below need no lock: ReadBatch runs once at a time, and the
	// acknowledgement function changes them only while ReadBatch waits for it.
	turns    []turn               // what is left of the round
	cursors  map[string]*cursor   // of every file seen since the start, by path
	saved    map[string]string    // hash of what this input last loaded or saved, by path
	unsaved  map[string]*cursor   // the cursors that could not be saved, by path
	inFlight chan struct{}        // closed once the batch in flight is acknowledged
	reported map[string]time.Time // when each lasting problem was logged
	lookSoon bool                 // whether the next round starts after secondLook
	columns  string               // the column names of the last file that was read from its start
}

// field reads one config field and collects its error.
func field[T any](errs *[]error, get func(...string) (T, error), path ...string) T {
	v, err := get(path...)
	if err != nil {
		*errs = append(*errs, err)
	}
	return v
}

func newCSVPoll(conf *service.ParsedConfig, mgr *service.Resources) (*csvPoll, error) {
	var errs []error
	patterns := field(&errs, conf.FieldStringList, "paths")
	delimiter := field(&errs, conf.FieldString, "delimiter")
	encodingName := field(&errs, conf.FieldString, "encoding")
	c := &csvPoll{
		parseHeader:  field(&errs, conf.FieldBool, "parse_header_row"),
		lazyQuotes:   field(&errs, conf.FieldBool, "lazy_quotes"),
		batchCount:   field(&errs, conf.FieldInt, "batch_count"),
		pollInterval: field(&errs, conf.FieldDuration, "poll_interval"),
		lastRowWait:  field(&errs, conf.FieldDuration, "last_row_wait"),
		onBadRow:     field(&errs, conf.FieldString, "on_bad_row"),
		onReplaced:   field(&errs, conf.FieldString, "cursor", "on_replaced"),
		cursorKey:    field(&errs, conf.FieldString, "cursor", "key"),
		cache:        field(&errs, conf.FieldString, "cursor", "cache"),
		mgr:          mgr,
		log:          errclass.NewLogger(mgr, classifier),
		badRows:      mgr.Metrics().NewCounter("csv_poll_bad_rows"),
		cursors:      map[string]*cursor{},
		saved:        map[string]string{},
		unsaved:      map[string]*cursor{},
		reported:     map[string]time.Time{},
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	if len(patterns) == 0 {
		return nil, errors.New("paths must list at least one file")
	}
	for _, pattern := range patterns {
		if strings.TrimSpace(pattern) == "" || !doublestar.ValidatePathPattern(pattern) {
			return nil, fmt.Errorf("paths: %q is not a path or glob pattern", pattern)
		}
		abs, err := filepath.Abs(pattern)
		if err != nil {
			return nil, fmt.Errorf("paths: %w", err)
		}
		c.paths = append(c.paths, abs)
	}
	if err := errors.Join(
		oneOf("encoding", encodingName, slices.Sorted(maps.Keys(encodings))...),
		oneOf("on_bad_row", c.onBadRow, skip, stop),
		oneOf("cursor.on_replaced", c.onReplaced, readFromStart, skipToEnd, stop),
	); err != nil {
		return nil, err
	}
	if enc := encodings[encodingName]; enc != nil {
		c.decoder = enc.NewDecoder()
	}
	var size int
	c.comma, size = utf8.DecodeRuneInString(delimiter)
	if size == 0 || size != len(delimiter) || strings.ContainsRune("\"\r\n\uFFFD", c.comma) {
		return nil, fmt.Errorf(`delimiter must be one character other than a quote or a line break, not %q; write a tab as "\t" in double quotes`, delimiter)
	}
	if c.decoder != nil && c.comma >= utf8.RuneSelf {
		return nil, fmt.Errorf("delimiter must be an ASCII character when encoding is %s, not %q", encodingName, delimiter)
	}
	if c.pollInterval < minPollInterval {
		return nil, fmt.Errorf("poll_interval must be at least %s, not %s", minPollInterval, c.pollInterval)
	}
	if c.lastRowWait < 0 {
		return nil, fmt.Errorf("last_row_wait must not be negative, not %s", c.lastRowWait)
	}
	if c.batchCount < 1 {
		return nil, fmt.Errorf("batch_count must be at least 1, not %d", c.batchCount)
	}
	if !cursorKeyPattern.MatchString(c.cursorKey) {
		return nil, fmt.Errorf("cursor.key may only have letters, digits, '.', '_' and '-', not %q", c.cursorKey)
	}
	if c.cache != "" && !mgr.HasCache(c.cache) {
		return nil, fmt.Errorf("cursor.cache: there is no cache_resources entry with the label %q", c.cache)
	}
	return c, nil
}

func oneOf(name string, value string, allowed ...string) error {
	if slices.Contains(allowed, value) {
		return nil
	}
	return fmt.Errorf("%s must be one of %s, not %q", name, strings.Join(allowed, ", "), value)
}

// Connect checks that cursors can be saved and starts the first round.
func (c *csvPoll) Connect(ctx context.Context) error {
	if c.cache == "" {
		if err := checkWritable(cursorDir); err != nil {
			return classifier.EnrichForLog(kindCursorFailed.Errorf("cursors cannot be saved: %w", err))
		}
	}
	c.turns = c.scan(ctx)
	return nil
}

// ReadBatch waits until the previous batch is acknowledged, and then for the
// next rows. Problems with a file are logged, not returned: they do not stop
// the other files, and the next round tries again.
func (c *csvPoll) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	if c.inFlight != nil {
		select {
		case <-c.inFlight:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
	for {
		// Reading on without saving would send more than one batch again after
		// a crash.
		for _, cur := range c.unsaved {
			c.advance(ctx, cur)
		}
		if len(c.unsaved) == 0 {
			if batch, next := c.nextBatch(ctx); len(batch) > 0 {
				return batch, c.ackFunc(next, len(batch)), nil
			}
		}
		wait := c.pollInterval
		if c.lookSoon {
			wait = min(wait, secondLook)
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
		c.turns = c.scan(ctx)
	}
}

// Close has nothing to close: no file stays open between two reads.
func (c *csvPoll) Close(context.Context) error { return nil }

// ackFunc returns the function that moves the cursor to next once the output
// accepted the batch in flight.
func (c *csvPoll) ackFunc(next *cursor, rows int) service.AckFunc {
	done := make(chan struct{})
	c.inFlight = done
	var once sync.Once
	return func(ctx context.Context, err error) error {
		once.Do(func() {
			defer close(done)
			if err != nil {
				// Only with auto_replay_nacks: false. Otherwise the wrapper sends
				// the batch again until the output accepts it.
				c.log.Warn(kindBatchRejected.Errorf("the output rejected %d rows of %s before line %d, they are dropped: %w", rows, next.Path, next.Line, err))
			}
			c.advance(ctx, next)
		})
		return nil
	}
}

// nextBatch reads the next rows of the round. It returns no batch when the
// round is over.
func (c *csvPoll) nextBatch(ctx context.Context) (service.MessageBatch, *cursor) {
	for len(c.turns) > 0 && len(c.unsaved) == 0 && ctx.Err() == nil {
		p, err := c.readPage(c.turns[0])
		if err != nil {
			c.report(c.log.Error, err)
		}
		if err != nil || !p.more {
			c.turns = c.turns[1:]
		}
		if err != nil || p.next == nil {
			continue
		}
		if len(p.batch) > 0 {
			return p.batch, p.next
		}
		// Only bad rows and blank lines: no acknowledgement to wait for.
		c.advance(ctx, p.next)
	}
	return nil, nil
}

// scan starts a round. It gives every file that is new, renamed or replaced
// its cursor, and returns the files with something to read.
func (c *csvPoll) scan(ctx context.Context) []turn {
	maps.DeleteFunc(c.reported, func(_ string, at time.Time) bool { return time.Since(at) >= reportInterval })
	c.lookSoon = false
	files := c.matchPaths()
	infos := make(map[string]os.FileInfo, len(files)) // of the files, nil if one cannot be read
	state := make(map[string]fit, len(files))
	first := map[string]bool{} // files not seen since the start
	for _, path := range files {
		if ctx.Err() != nil {
			return nil
		}
		first[path] = c.cursors[path] == nil
		var err error
		infos[path], state[path], err = c.check(ctx, path)
		if err != nil && !errors.Is(err, fs.ErrNotExist) { // otherwise it was deleted just now
			c.report(c.log.Error, err)
		}
	}
	c.followRenames(ctx, infos, state)

	var turns []turn
	logged := 0
	for _, path := range files {
		info, how, cur := infos[path], state[path], c.cursors[path]
		if info == nil {
			continue
		}
		if how >= partly {
			// Look twice, because a rotation may be under way. A program that is
			// writing the file again gets more time.
			if cur.misfitSince.IsZero() {
				cur.misfitSince, c.lookSoon = time.Now(), true
				continue
			}
			if how == partly && time.Since(cur.misfitSince) < rewriteWait {
				continue
			}
			if err := c.handleReplaced(ctx, path); err != nil {
				c.report(c.log.Error, err)
				continue
			}
			cur = c.cursors[path]
		}
		cur.misfitSince = time.Time{}
		if how != lastRowChanged { // it stays changed until the row is read again
			cur.Size, cur.ModTime, cur.info = info.Size(), info.ModTime(), info
		}
		if first[path] && logged < maxStartLogs {
			logged++
			c.log.Infof("Reading %s from line %d, its cursor is %s", path, cur.Line, c.storageKey(path))
		}
		if how == lastRowChanged || info.Size() > cur.Offset && !cur.idle {
			turns = append(turns, turn{path: path, limit: info.Size()})
		}
	}
	return turns
}

// check looks at a file at the start of a round: how it fits its cursor, which
// is loaded the first time.
func (c *csvPoll) check(ctx context.Context, path string) (os.FileInfo, fit, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, 0, kindFileUnreadable.Errorf("%w", err)
	}
	cur := c.cursors[path]
	if cur == nil {
		if cur, err = c.loadCursor(ctx, path); err != nil {
			return nil, 0, err
		}
		c.cursors[path] = cur
	}
	if info.Size() == cur.Size && info.ModTime().Equal(cur.ModTime) {
		return info, fits, nil
	}
	cur.idle = false
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, kindFileUnreadable.Errorf("%w", err)
	}
	defer func() { _ = f.Close() }()
	how, err := cur.compare(f)
	if err != nil {
		return nil, 0, kindFileUnreadable.Errorf("%w", err)
	}
	return info, how, nil
}

// followRenames moves the cursor of every file that has a new name now, as
// after a log rotation, and reports files that are gone with unread rows.
func (c *csvPoll) followRenames(ctx context.Context, infos map[string]os.FileInfo, state map[string]fit) {
	var lost []*cursor // their file is gone, or has other content now
	for path, cur := range c.cursors {
		if _, there := infos[path]; cur.Offset > 0 && (!there || state[path] != fits) {
			lost = append(lost, cur)
		}
	}
	// Find them all before moving a cursor, because a rotation can rename
	// several files at once.
	renamed := map[string]*cursor{} // by the new name
	for path, how := range state {
		if how != fits && len(lost) > 0 {
			if old := renamedFrom(path, infos[path], lost, state); old != nil {
				renamed[path] = old
			}
		}
	}
	for path, old := range renamed {
		c.log.Infof("%s was renamed to %s, reading on at line %d", old.Path, path, old.Line)
		moved := *old
		moved.Path = path
		c.advance(ctx, &moved)
		state[path] = fits
	}
	for _, old := range renamed {
		if renamed[old.Path] == nil {
			c.advance(ctx, newCursor(old.Path))
			state[old.Path] = unread
		}
	}
	for path, cur := range c.cursors {
		if _, there := infos[path]; there || cur.info == nil {
			continue
		}
		if cur.Size > cur.Offset && !cur.idle {
			c.report(c.log.Warn, kindFileUnreadable.Errorf("%s is gone, and its last %d bytes were not read", path, cur.Size-cur.Offset))
		}
		cur.info = nil // so that it is reported once
	}
}

// renamedFrom returns the cursor of the file that is now called path, or nil.
func renamedFrom(path string, info os.FileInfo, lost []*cursor, state map[string]fit) *cursor {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer func() { _ = f.Close() }()
	start, err := readUpTo(f, 0, startSize)
	if err != nil {
		return nil
	}
	for _, old := range lost {
		// The rows alone are proof only if the old file was rotated. Otherwise it
		// must be the same file, because a new export can have the same rows as a
		// deleted one, and two machines the same state.
		sameFile := info.Size() == old.Size && info.ModTime().Equal(old.ModTime) ||
			info.Size() > old.Size && old.info != nil && os.SameFile(old.info, info)
		rotated := state[old.Path] >= partly && state[path] != lastRowChanged
		if !sameFile && !rotated || !bytes.HasPrefix(start, old.Start) {
			continue
		}
		if how, err := old.compare(f); err == nil && how == fits {
			return old
		}
	}
	return nil
}

// matchPaths expands paths: in their order, by name within a glob, and each
// file once.
func (c *csvPoll) matchPaths() []string {
	var files []string
	seen := map[string]bool{}
	for _, pattern := range c.paths {
		found := []string{pattern}
		// An existing file is taken by its name, which may have brackets.
		info, err := os.Stat(pattern)
		if err != nil || info.IsDir() {
			found, _ = doublestar.FilepathGlob(pattern, doublestar.WithFilesOnly()) // the pattern was checked at start
			slices.Sort(found)
		}
		if len(found) == 0 {
			folder, _ := doublestar.SplitPattern(filepath.ToSlash(pattern))
			if _, dirErr := os.ReadDir(filepath.FromSlash(folder)); dirErr != nil {
				c.report(c.log.Error, kindFileUnreadable.Errorf("no file matches %s: %w", pattern, dirErr))
			} else if err == nil {
				c.report(c.log.Error, kindFileUnreadable.Errorf("%s is a folder; add which files to read, such as /*.csv", pattern))
			} else {
				// Only a warning: many programs delete a file and write it again.
				c.report(c.log.Warn, kindFileUnreadable.Errorf("no file matches %s", pattern))
			}
		}
		for _, path := range found {
			if !seen[path] {
				seen[path] = true
				files = append(files, path)
			}
		}
	}
	return files
}

// handleReplaced applies cursor.on_replaced to a file with other content than
// what was read. An error means that the file must not be read.
func (c *csvPoll) handleReplaced(ctx context.Context, path string) error {
	what := fmt.Sprintf("%s was replaced, truncated or edited above line %d", path, c.cursors[path].Line)
	next := newCursor(path)
	switch c.onReplaced {
	case stop:
		return kindFileReplaced.Errorf("%s, and cursor.on_replaced is %s", what, stop)
	case skipToEnd:
		var err error
		if next, err = endOf(path); err != nil {
			return kindFileUnreadable.Errorf("%w", err)
		}
	}
	c.report(c.log.Warn, kindFileReplaced.Errorf("%s, reading on at line %d", what, next.Line))
	c.advance(ctx, next)
	return nil
}

// page is what one read of a file gives.
type page struct {
	batch service.MessageBatch
	next  *cursor // the position after the read; nil when nothing was read
	more  bool    // whether the turn goes on
}

// readPage reads up to batch_count rows after the cursor of a file.
func (c *csvPoll) readPage(t turn) (*page, error) {
	f, err := os.Open(t.path)
	if errors.Is(err, fs.ErrNotExist) {
		return &page{}, nil // it was deleted since the round started
	}
	if err != nil {
		return nil, kindFileUnreadable.Errorf("%w", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, kindFileUnreadable.Errorf("%w", err)
	}
	cur := c.cursors[t.path]
	how, err := cur.compare(f)
	if err != nil {
		return nil, kindFileUnreadable.Errorf("%w", err)
	}
	from := cur.position
	if how == lastRowChanged {
		from = cur.LastRow
	}
	limit := min(t.limit, info.Size())
	if how >= partly || limit <= from.Offset {
		return &page{}, nil // it changed since the round started; the next one handles it
	}
	header, rowsStart, err := c.readHeader(f, info.Size())
	if err != nil {
		return nil, kindBadFormat.Errorf("%s: %w", t.path, err)
	}
	if c.parseHeader && header == nil {
		if cur.partUnchangedFor(0, info.Size()) >= openQuoteWait {
			c.report(c.log.Warn, kindRowIncomplete.Errorf("%s is not read, because its header row has no line break", t.path))
		}
		return &page{}, nil
	}

	chunk := make([]byte, min(limit-from.Offset, maxRowSize))
	if _, err = f.ReadAt(chunk, from.Offset); err != nil {
		return nil, kindFileUnreadable.Errorf("reading %s: %w", t.path, err)
	}
	cut := from.Offset+int64(len(chunk)) < limit // whether the chunk ends before the turn does
	// Windows reserves the full size of a file before it copies the content, so
	// zeros at the end are bytes that are not written yet.
	unwritten := chunk[len(chunk)-1] == 0
	if unwritten {
		chunk, cut = bytes.TrimRight(chunk, "\x00"), false
	}

	start := 0
	if from.Offset == 0 {
		start = min(int(rowsStart), len(chunk))
	}
	pos := start // everything in chunk before pos is read
	line := from.Line + countLines(chunk[:start])
	lastPos, lastLine := -1, int64(0) // of the last row that was read
	names := uniqueNames(header)
	p := &page{}
	var bad []error // the first bad rows
	badCount := 0
	waiting := false

	rowsFrom := pos // where r started in chunk
	r, end := c.newReader(bytes.NewReader(chunk[pos:]), len(header))
	for len(p.batch) < c.batchCount {
		// A power cut can leave zeros at the end of a file, which stay there
		// when the writer goes on after them.
		if zeros := len(chunk[pos:]) - len(bytes.TrimLeft(chunk[pos:], "\x00")); zeros > 0 {
			pos += zeros
			rowsFrom = pos
			r, end = c.newReader(bytes.NewReader(chunk[pos:]), len(header))
		}
		fields, rowErr := r.Read()
		if errors.Is(rowErr, io.EOF) { // only blank lines are left
			if cut {
				line += countLines(chunk[pos:])
				pos = len(chunk)
			}
			cur.idle = !cut && !unwritten
			break
		}
		blank := blankLines(chunk[pos:])
		line += countLines(chunk[pos : pos+blank])
		pos += blank
		rowEnd := rowsFrom + int(r.InputOffset())
		firstLine := bytes.IndexByte(chunk[pos:], '\n') + 1 // the length of the row's first line, 0 without a line break
		offset := from.Offset + int64(pos)

		if end.reached { // the row is not complete
			if cut && pos > start {
				break // the next read starts with this row
			}
			switch {
			case cut:
				rowErr = errors.New("it is longer than 1 MiB, probably because a quote is not closed")
			case firstLine > 0:
				rowErr = errors.New("a quote is not closed")
				waiting = cur.partUnchangedFor(offset, int64(firstLine)) < cmp.Or(c.lastRowWait, openQuoteWait)
			default: // a last row without a line break
				waiting = cur.partUnchangedFor(offset, int64(len(chunk)-pos)) < c.lastRowWait || c.lastRowWait == 0 || unwritten
				if !waiting && rowErr != nil {
					waiting = true // the rest of it may still come
					c.report(c.log.Warn, kindRowIncomplete.Errorf("line %d of %s is not sent, because it has no line break and is not complete: %w",
						line, t.path, describe(rowErr, len(fields), len(header))))
				}
			}
			if waiting {
				break
			}
		}

		if rowErr != nil {
			if c.onBadRow == stop && pos > start {
				break // send the rows before it first
			}
			rowErr = fmt.Errorf("line %d of %s (byte %d): %w", line, t.path, offset, describe(rowErr, len(fields), len(header)))
			if c.onBadRow == stop {
				return nil, kindBadRow.Errorf("reading stops at %w", rowErr)
			}
			if badCount++; badCount <= maxBadRowLogs {
				bad = append(bad, rowErr)
			}
			// Go on after the row's first line: when a quote is missing, the
			// parser takes the rows after it for a part of this one.
			rowEnd = len(chunk)
			if firstLine > 0 {
				rowEnd = pos + firstLine
			}
			rowsFrom = rowEnd
			r, end = c.newReader(bytes.NewReader(chunk[rowEnd:]), len(header))
		} else if c.decode(fields); !slices.Equal(fields, header) { // some exports repeat the header row
			p.batch = append(p.batch, newMessage(fields, names, t.path, line, offset, info.ModTime()))
		}
		lastPos, lastLine = pos, line
		line += countLines(chunk[pos:rowEnd])
		pos = rowEnd
	}

	if from.Offset == 0 && badCount > len(p.batch) {
		// Dropping the rows would lose them for good, also once the settings are right.
		question := ""
		if c.parseHeader {
			question = fmt.Sprintf("; is %.100q its header row?", strings.Join(header, string(c.comma)))
		}
		return nil, kindBadFormat.Errorf("%s is not read, because %d of its first %d rows are bad, the first one in %w%s",
			t.path, badCount, badCount+len(p.batch), bad[0], question)
	}
	for _, rowErr := range bad {
		c.log.Warn(kindBadRow.Errorf("dropped %w", rowErr))
	}
	if badCount > len(bad) {
		c.log.Warn(kindBadRow.Errorf("dropped %d more rows of %s before line %d", badCount-len(bad), t.path, line))
	}
	c.badRows.Incr(int64(badCount))
	if c.decoder == nil && !utf8.Valid(chunk[:pos]) {
		c.report(c.log.Warn, kindNotUTF8.Errorf("%s is not UTF-8, so some characters are garbled; set encoding, for example to windows-1252", t.path))
	}
	if from.Offset == 0 && len(p.batch) > 0 && c.parseHeader {
		c.noteColumns(t.path, header)
	}
	if pos == start {
		return p, nil
	}
	if lastPos < 0 {
		lastPos, lastLine = pos, line
	}
	p.next = &cursor{
		Path:     t.path,
		position: position{Offset: from.Offset + int64(pos), Line: line},
		LastRow:  position{Offset: from.Offset + int64(lastPos), Line: lastLine},
		Row:      hash(chunk[lastPos:pos]),
		Size:     info.Size(),
		ModTime:  info.ModTime(),
		info:     info,
	}
	if err = p.next.remember(f); err != nil {
		return nil, kindFileUnreadable.Errorf("%w", err)
	}
	p.more = !waiting && p.next.Offset < limit
	return p, nil
}

// noteColumns logs the column names of the first file, and warns when a file
// has others: a program that empties its log may not write the header again, so
// that the first row is taken for it.
func (c *csvPoll) noteColumns(path string, header []string) {
	columns := fmt.Sprintf("%q", header)
	if c.columns == "" {
		c.log.Infof("The columns of %s are %s", path, columns)
	} else if columns != c.columns {
		c.report(c.log.Warn, kindColumnsChanged.Errorf("the columns of %s are %s, but in the file before they were %s", path, columns, c.columns))
	}
	c.columns = columns
}

// readHeader returns the column names and the offset of the first row. The
// names are nil without parse_header_row, and as long as the header row is not
// complete.
func (c *csvPoll) readHeader(f io.ReaderAt, size int64) ([]string, int64, error) {
	mark, err := readUpTo(f, 0, 4)
	if err != nil {
		return nil, 0, err
	}
	var start int64
	switch {
	case bytes.HasPrefix(mark, []byte("\xEF\xBB\xBF")):
		start = 3
	case bytes.HasPrefix(mark, []byte("\xFF\xFE")), bytes.HasPrefix(mark, []byte("\xFE\xFF")):
		return nil, 0, errors.New("the file is UTF-16, which is not supported; export it as UTF-8")
	case bytes.HasPrefix(mark, []byte("\x1F\x8B")), bytes.HasPrefix(mark, []byte("PK\x03\x04")):
		return nil, 0, errors.New("it is a compressed file or an Excel workbook, not a CSV file; change paths so that they do not match it")
	case bytes.HasPrefix(mark, []byte("\x00")):
		return nil, 0, nil // not written yet, see readPage
	}
	if !c.parseHeader {
		return nil, start, nil
	}
	r, end := c.newReader(io.NewSectionReader(f, start, min(size-start, maxRowSize)), 0)
	header, err := r.Read()
	switch {
	case end.reached && size-start > maxRowSize:
		return nil, 0, errors.New("the header row is longer than 1 MiB")
	case errors.Is(err, io.EOF), err == nil && end.reached:
		return nil, 0, nil
	case err != nil:
		return nil, 0, fmt.Errorf("header row: %w", describe(err, 0, 0))
	}
	c.decode(header)
	if len(header) == 1 && strings.ContainsAny(header[0], ",;\t|") {
		return nil, 0, fmt.Errorf("the header row %q is a single column with delimiter %q; set the delimiter that the file uses", header[0], c.comma)
	}
	return header, start + r.InputOffset(), nil
}

// endWatcher tells whether a csv.Reader ran out of input in the middle of a
// row. Its error does not tell: with lazy_quotes, a row with an open quote is
// returned without one.
type endWatcher struct {
	src     io.Reader
	reached bool
}

func (w *endWatcher) Read(p []byte) (int, error) {
	n, err := w.src.Read(p)
	w.reached = w.reached || errors.Is(err, io.EOF)
	return n, err
}

// newReader parses rows that must have as many fields as there are columns. 0
// columns accept any row.
func (c *csvPoll) newReader(src io.Reader, columns int) (*csv.Reader, *endWatcher) {
	w := &endWatcher{src: src}
	r := csv.NewReader(w)
	r.Comma = c.comma
	r.LazyQuotes = c.lazyQuotes
	r.FieldsPerRecord = columns
	if columns == 0 {
		r.FieldsPerRecord = -1
	}
	return r, w
}

// partUnchangedFor returns how long the incomplete row at offset has been the
// same. length is that of its first line: it grows while the row is being
// written, but not when an open quote makes the row take in later ones.
func (cur *cursor) partUnchangedFor(offset int64, length int64) time.Duration {
	if part := [2]int64{offset, length}; part != cur.part {
		cur.part, cur.partSince = part, time.Now()
	}
	return time.Since(cur.partSince)
}

func (c *csvPoll) decode(fields []string) {
	if c.decoder == nil {
		return
	}
	for i, v := range fields {
		if s, err := c.decoder.String(v); err == nil {
			fields[i] = s
		}
	}
}

func newMessage(fields []string, names []any, path string, line int64, offset int64, modTime time.Time) *service.Message {
	msg := service.NewMessage(nil)
	if names == nil {
		row := make([]any, len(fields))
		for i, v := range fields {
			row[i] = v
		}
		msg.SetStructuredMut(row)
	} else {
		row := make(map[string]any, len(fields))
		for i, v := range fields {
			row[names[i].(string)] = v
		}
		msg.SetStructuredMut(row)
		msg.MetaSetMut("header", names)
	}
	msg.MetaSetMut("path", path)
	msg.MetaSetMut("line", line)
	msg.MetaSetMut("offset", offset)
	msg.MetaSetMut("mod_time", modTime.UTC().Format(time.RFC3339))
	msg.MetaSetMut("mod_time_unix", modTime.Unix())
	return msg
}

// uniqueNames adds a number to a column name that was used before, so that no
// column overwrites another one: unit, unit_2. The names are strings, in the
// type that Bloblang needs to take the metadata field for an array.
func uniqueNames(header []string) []any {
	var names []any
	for _, name := range header {
		unique := name
		for n := 2; slices.Contains(names, any(unique)); n++ {
			unique = fmt.Sprintf("%s_%d", name, n)
		}
		names = append(names, unique)
	}
	return names
}

// describe drops the line numbers from an error of the CSV parser, which count
// from where the parser started and not from the start of the file.
func describe(err error, fields int, columns int) error {
	var parseErr *csv.ParseError
	switch {
	case errors.Is(err, csv.ErrFieldCount):
		return fmt.Errorf("it has %d values, but the header has %d", fields, columns)
	case errors.As(err, &parseErr):
		return fmt.Errorf("%w (see lazy_quotes)", parseErr.Err)
	default:
		return err
	}
}

func countLines(b []byte) int64 { return int64(bytes.Count(b, []byte("\n"))) }

// blankLines returns the length of the blank lines at the start of b, which
// the CSV parser skips.
func blankLines(b []byte) int {
	n := 0
	for {
		switch rest := b[n:]; {
		case bytes.HasPrefix(rest, []byte("\n")):
			n++
		case bytes.HasPrefix(rest, []byte("\r\n")):
			n += 2
		default:
			return n
		}
	}
}

// fit is how a file compares to its cursor.
type fit int

const (
	fits           fit = iota // it has the rows that were read
	lastRowChanged            // it has them, except for the last one
	unread                    // no row was read yet
	partly                    // it is shorter, but starts the same: a program may be writing it again
	differs
)

func (cur *cursor) compare(f io.ReaderAt) (fit, error) {
	if cur.Offset == 0 {
		return unread, nil
	}
	start, before, err := cur.context(f)
	if err != nil {
		return 0, err
	}
	if !bytes.Equal(start, cur.Start) || hash(before) != cur.Before {
		// What is missing, or reads as zeros, is not written yet.
		unwritten := int64(len(before)) < min(cur.LastRow.Offset, beforeSize) || bytes.HasSuffix(before, []byte{0})
		if unwritten && bytes.HasPrefix(cur.Start, bytes.TrimRight(start, "\x00")) {
			return partly, nil
		}
		return differs, nil
	}
	length := cur.Offset - cur.LastRow.Offset
	row, err := readUpTo(f, cur.LastRow.Offset, length+1)
	switch {
	case err != nil:
		return 0, err
	case int64(len(row)) < length, hash(row[:length]) != cur.Row:
		return lastRowChanged, nil
	case length > 0 && row[length-1] != '\n' && len(bytes.Trim(row[length:], "\r\n\x00")) > 0:
		return lastRowChanged, nil // it was read without a line break, and its line goes on
	}
	return fits, nil
}

// context reads the start of a file and the content before the last row.
func (cur *cursor) context(f io.ReaderAt) ([]byte, []byte, error) {
	start, startErr := readUpTo(f, 0, min(cur.LastRow.Offset, startSize))
	n := min(cur.LastRow.Offset, beforeSize)
	before, beforeErr := readUpTo(f, cur.LastRow.Offset-n, n)
	return start, before, errors.Join(startErr, beforeErr)
}

// remember notes the content before the last row, for compare.
func (cur *cursor) remember(f io.ReaderAt) error {
	start, before, err := cur.context(f)
	cur.Start, cur.Before = start, hash(before)
	return err
}

// readUpTo reads n bytes, or fewer at the end of the file.
func readUpTo(f io.ReaderAt, offset int64, n int64) ([]byte, error) {
	buf := make([]byte, n)
	read, err := f.ReadAt(buf, offset)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return buf[:read], err
}

// hash returns a short hash, or nothing for no bytes.
func hash(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// endOf returns the cursor after the last complete line of a file.
func endOf(path string) (*cursor, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	cur := newCursor(path)
	buf := make([]byte, 64<<10)
	for read := int64(0); ; {
		n, readErr := f.Read(buf)
		if i := bytes.LastIndexByte(buf[:n], '\n'); i >= 0 {
			cur.Offset = read + int64(i) + 1
			cur.Line += countLines(buf[:n])
		}
		read += int64(n)
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	cur.LastRow = cur.position
	return cur, cur.remember(f)
}

// advance moves the cursor of a file and saves it. ReadBatch reads nothing as
// long as a cursor could not be saved.
func (c *csvPoll) advance(ctx context.Context, cur *cursor) {
	c.cursors[cur.Path] = cur
	if err := c.saveCursor(ctx, cur); err != nil {
		c.unsaved[cur.Path] = cur
		c.report(c.log.Error, kindCursorFailed.Errorf("the cursor of %s cannot be saved, reading stops until it can: %w", cur.Path, err))
		return
	}
	delete(c.unsaved, cur.Path)
}

func (c *csvPoll) saveCursor(ctx context.Context, cur *cursor) error {
	data, err := json.Marshal(cur)
	if err != nil {
		return err
	}
	stored, err := c.load(ctx, cur.Path)
	if err != nil {
		return err
	}
	if stored != nil && hash(stored) != c.saved[cur.Path] {
		c.report(c.log.Error, kindCursorShared.Errorf("the saved cursor of %s was changed by someone else, probably by another flow that reads the same file; rows can be skipped or sent again after a restart, so give each flow its own cursor.key", cur.Path))
	}
	if err := c.store(ctx, cur.Path, data); err != nil {
		return err
	}
	c.saved[cur.Path] = hash(data)
	return nil
}

// loadCursor returns the saved cursor of a file, or a new one.
func (c *csvPoll) loadCursor(ctx context.Context, path string) (*cursor, error) {
	data, err := c.load(ctx, path)
	if err != nil {
		return nil, kindCursorFailed.Errorf("the cursor of %s cannot be loaded, so the file is not read: %w", path, err)
	}
	if data == nil {
		return newCursor(path), nil
	}
	cur := &cursor{}
	if err := json.Unmarshal(data, cur); err != nil || cur.Path != path || cur.LastRow.Offset < 0 || cur.LastRow.Offset > cur.Offset {
		return nil, kindCursorFailed.Errorf("the saved cursor %s of %s is damaged, so the file is not read; delete the cursor to read the file from the start", c.storageKey(path), path)
	}
	c.saved[path] = hash(data)
	return cur, nil
}

// storageKey names the cursor after the file's path, so that changes to the
// configuration keep it.
func (c *csvPoll) storageKey(path string) string {
	return c.cursorKey + "-" + hash([]byte(path))
}

func cursorFile(key string) string { return filepath.Join(cursorDir, key+".json") }

// load returns what is saved for a file, or nil.
func (c *csvPoll) load(ctx context.Context, path string) ([]byte, error) {
	var data []byte
	var err error
	if c.cache == "" {
		data, err = os.ReadFile(cursorFile(c.storageKey(path)))
	} else if accessErr := c.mgr.AccessCache(ctx, c.cache, func(cache service.Cache) {
		data, err = cache.Get(ctx, c.storageKey(path))
	}); accessErr != nil {
		return nil, accessErr
	}
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, service.ErrKeyNotFound) {
		return nil, nil
	}
	return data, err
}

func (c *csvPoll) store(ctx context.Context, path string, data []byte) error {
	if c.cache == "" {
		return writeFile(cursorFile(c.storageKey(path)), data)
	}
	var err error
	if accessErr := c.mgr.AccessCache(ctx, c.cache, func(cache service.Cache) {
		err = cache.Set(ctx, c.storageKey(path), data, nil)
	}); accessErr != nil {
		return accessErr
	}
	return err
}

// writeFile replaces a file so that a power cut leaves the old or the new
// content, never a part of it.
func writeFile(path string, data []byte) error {
	tmp := fmt.Sprintf("%s.tmp-%d", path, os.Getpid()) // a second flow with the same cursor has its own
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		return errors.Join(err, os.Remove(tmp))
	}
	// The rename is only durable once the folder is synced. Windows cannot
	// sync a folder, so an error is ignored.
	if dir, err := os.Open(filepath.Dir(path)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}

func checkWritable(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".write-test-*")
	if err != nil {
		return err
	}
	return errors.Join(f.Close(), os.Remove(f.Name()))
}

// report logs a problem that can last, such as a missing file, once and then
// every reportInterval instead of on every poll.
func (c *csvPoll) report(log func(error), err error) {
	if _, found := c.reported[err.Error()]; !found && len(c.reported) < maxReports {
		c.reported[err.Error()] = time.Now()
		log(err)
	}
}
