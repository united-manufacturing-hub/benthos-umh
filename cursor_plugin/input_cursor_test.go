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

package cursor_plugin

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	_ "github.com/redpanda-data/connect/v4/public/components/sql/base"
	_ "modernc.org/sqlite"
)

// csvInput is the input of the CSV example in the ADR, with the Cursor_CSV
// template as read.
func csvInput(csvPath string, cursorPath string) string {
	return fmt.Sprintf(`
cursor:
  cursor_path: %s
  initial: '0'
  interval: 100ms
  advance: root = @next_offset
  read:
    - mapping: |
        let data = file(path: %q, no_cache: true).catch("".bytes())
        let header = $data.string().split("\n").index(0).catch("")
        let header_end = $header.bytes().length() + 1
        let start = if @cursor < $header_end || @cursor > $data.length() { $header_end } else { @cursor }
        let lines = $data.slice($start).catch("".bytes()).string().split("\n").slice(0, -1)
        let rows = $lines.filter(l -> l.trim() != "")
        meta next_offset = $start + $lines.map_each(l -> l.bytes().length() + 1).sum()
        root = if $rows.length() == 0 { deleted() } else { ($header + "\n" + $rows.join("\n")).parse_csv() }
    - unarchive:
        format: json_array
`, cursorPath, csvPath)
}

// csvPipeline is the pipeline of the CSV example in the ADR.
const csvPipeline = `
mapping: |
  let naive = this.created_at.trim()
  let guess = $naive.ts_parse("2006-01-02 15:04:05").ts_format("-07:00", "Europe/Berlin")
  let offset = ($naive + $guess).ts_parse("2006-01-02 15:04:05-07:00").ts_format("-07:00", "Europe/Berlin")
  root.order_id   = this.order_id
  root.customer   = this.customer
  root.quantity   = this.quantity.number()
  root.created_at = ($naive + $offset).ts_parse("2006-01-02 15:04:05-07:00").ts_format("2006-01-02T15:04:05Z", "UTC")
  meta umh_topic  = "umh.v1.acme.plant1._raw.orders"
`

const csvHeader = "order_id,customer,quantity,created_at\n"

// collector records every batch the output acknowledged.
type collector struct {
	mu      sync.Mutex
	batches [][]map[string]any
}

func (c *collector) consume(_ context.Context, b service.MessageBatch) error {
	rows := make([]map[string]any, 0, len(b))
	for _, m := range b {
		v, err := m.AsStructured()
		if err != nil {
			return err
		}
		rows = append(rows, v.(map[string]any))
	}
	c.mu.Lock()
	c.batches = append(c.batches, rows)
	c.mu.Unlock()
	return nil
}

func (c *collector) rows() []map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	var all []map[string]any
	for _, b := range c.batches {
		all = append(all, b...)
	}
	return all
}

func (c *collector) field(name string) []any {
	var out []any
	for _, r := range c.rows() {
		out = append(out, r[name])
	}
	return out
}

type runningStream struct {
	stream *service.Stream
	done   chan error
}

func startStream(input string, processors []string, consume service.MessageBatchHandlerFunc) *runningStream {
	GinkgoHelper()
	sb := service.NewStreamBuilder()
	Expect(sb.SetLoggerYAML("level: none")).To(Succeed())
	Expect(sb.AddInputYAML(input)).To(Succeed())
	for _, p := range processors {
		Expect(sb.AddProcessorYAML(p)).To(Succeed())
	}
	Expect(sb.AddBatchConsumerFunc(consume)).To(Succeed())
	stream, err := sb.Build()
	Expect(err).NotTo(HaveOccurred())

	rs := &runningStream{stream: stream, done: make(chan error, 1)}
	go func() { rs.done <- stream.Run(context.Background()) }()
	return rs
}

func (rs *runningStream) stop() {
	GinkgoHelper()
	Expect(rs.stream.StopWithin(5 * time.Second)).To(Succeed())
	Eventually(rs.done).WithTimeout(5 * time.Second).Should(Receive())
}

func appendFile(path string, data string) {
	GinkgoHelper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	Expect(err).NotTo(HaveOccurred())
	_, err = f.WriteString(data)
	Expect(err).NotTo(HaveOccurred())
	Expect(f.Close()).To(Succeed())
}

func readCursorFile(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(data)
}

func newTestInput(yaml string) *cursorInput {
	GinkgoHelper()
	conf, err := ConfigSpec.ParseYAML(yaml, service.GlobalEnvironment())
	Expect(err).NotTo(HaveOccurred())
	in, err := newCursorInput(conf, service.MockResources())
	Expect(err).NotTo(HaveOccurred())
	Expect(in.Connect(context.Background())).To(Succeed())
	return in
}

// inputBody turns the input YAML into the body of the cursor key, which is
// what ParseYAML expects.
func inputBody(yaml string) string {
	GinkgoHelper()
	body, ok := strings.CutPrefix(yaml, "\ncursor:\n")
	Expect(ok).To(BeTrue())
	lines := strings.Split(body, "\n")
	for i, l := range lines {
		lines[i] = strings.TrimPrefix(l, "  ")
	}
	return strings.Join(lines, "\n")
}

func orderIDs(b service.MessageBatch) []string {
	ids := make([]string, 0, len(b))
	for _, m := range b {
		v, err := m.AsStructured()
		Expect(err).NotTo(HaveOccurred())
		ids = append(ids, fmt.Sprint(v.(map[string]any)["order_id"]))
	}
	return ids
}

var _ = Describe("cursor input", func() {
	var dir, csvPath, cursorPath string

	BeforeEach(func() {
		dir = GinkgoT().TempDir()
		csvPath = filepath.Join(dir, "orders.csv")
		cursorPath = filepath.Join(dir, "cursors", "orders.json")
	})

	Describe("with the CSV example", func() {
		It("sends new orders once, holds back half-written rows, sends nothing again after a clean restart and reads a fresh export from the top", func() {
			Expect(os.WriteFile(csvPath, []byte(csvHeader+
				"1001,\"Acme, Inc.\",5,2026-01-15 10:00:00\n"+
				"1002,Beta GmbH,3,2026-07-15 10:00:00\n"), 0o644)).To(Succeed())

			out := &collector{}
			rs := startStream(csvInput(csvPath, cursorPath), []string{csvPipeline}, out.consume)

			By("converting winter and summer time to UTC and keeping a quoted comma in one field")
			Eventually(out.rows).WithTimeout(5 * time.Second).Should(HaveLen(2))
			Expect(out.rows()).To(Equal([]map[string]any{
				{"order_id": "1001", "customer": "Acme, Inc.", "quantity": float64(5), "created_at": "2026-01-15T09:00:00Z"},
				{"order_id": "1002", "customer": "Beta GmbH", "quantity": float64(3), "created_at": "2026-07-15T08:00:00Z"},
			}))

			By("holding back a row until its line ends")
			appendFile(csvPath, "1003,Gamma,7,2026-07-1")
			Consistently(out.rows).WithTimeout(300 * time.Millisecond).Should(HaveLen(2))
			appendFile(csvPath, "5 10:00:00\n")
			Eventually(func() []any { return out.field("order_id") }).WithTimeout(5 * time.Second).
				Should(Equal([]any{"1001", "1002", "1003"}))

			info, err := os.Stat(csvPath)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func() string { return readCursorFile(cursorPath) }).WithTimeout(5 * time.Second).
				Should(Equal(fmt.Sprint(info.Size())))
			rs.stop()

			By("sending nothing after a clean restart")
			out = &collector{}
			rs = startStream(csvInput(csvPath, cursorPath), []string{csvPipeline}, out.consume)
			Consistently(out.rows).WithTimeout(500 * time.Millisecond).Should(BeEmpty())

			By("reading a shorter fresh export from the top")
			Expect(os.WriteFile(csvPath, []byte(csvHeader+"2001,Delta,1,2026-03-01 12:00:00\n"), 0o644)).To(Succeed())
			Eventually(func() []any { return out.field("order_id") }).WithTimeout(5 * time.Second).
				Should(Equal([]any{"2001"}))
			Consistently(func() []any { return out.field("order_id") }).WithTimeout(300 * time.Millisecond).
				Should(Equal([]any{"2001"}))
			rs.stop()
		})

		It("keeps the cursor while the output rejects the batch, and sends the held batch again without reading", func() {
			Expect(os.WriteFile(csvPath, []byte(csvHeader+"1001,Acme,5,2026-01-15 10:00:00\n"), 0o644)).To(Succeed())

			var reject atomic.Bool
			var attempts atomic.Int32
			reject.Store(true)
			out := &collector{}
			rs := startStream(csvInput(csvPath, cursorPath), []string{csvPipeline},
				func(ctx context.Context, b service.MessageBatch) error {
					attempts.Add(1)
					if reject.Load() {
						return errors.New("output unavailable")
					}
					return out.consume(ctx, b)
				})

			Eventually(attempts.Load).WithTimeout(5 * time.Second).Should(BeNumerically(">=", 3))
			Expect(readCursorFile(cursorPath)).To(BeEmpty())

			// A row that arrives while the batch is held must not join it: the
			// held batch is sent again as it was, and read does not run again.
			appendFile(csvPath, "1002,Beta,3,2026-01-15 11:00:00\n")
			time.Sleep(100 * time.Millisecond)
			Expect(readCursorFile(cursorPath)).To(BeEmpty())
			reject.Store(false)

			Eventually(func() []any { return out.field("order_id") }).WithTimeout(5 * time.Second).
				Should(Equal([]any{"1001", "1002"}))
			out.mu.Lock()
			Expect(out.batches).To(HaveLen(2))
			out.mu.Unlock()
			rs.stop()
		})
	})

	Describe("with a SQLite table", func() {
		It("delivers only the new row after a restart", func() {
			dbPath := filepath.Join(dir, "erp.db")
			db, err := sql.Open("sqlite", dbPath)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(db.Close)
			_, err = db.Exec(`CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, customer TEXT, quantity INTEGER)`)
			Expect(err).NotTo(HaveOccurred())
			_, err = db.Exec(`INSERT INTO orders (customer, quantity) VALUES ('Acme', 5), ('Beta', 3)`)
			Expect(err).NotTo(HaveOccurred())

			input := fmt.Sprintf(`
cursor:
  cursor_path: %s
  initial: '0'
  interval: 100ms
  advance: root = this.id
  read:
    - sql_raw:
        driver: sqlite
        dsn: %s
        query: SELECT id, customer, quantity FROM orders WHERE id > ? ORDER BY id LIMIT 1000
        args_mapping: root = [ @cursor ]
    - unarchive:
        format: json_array
`, cursorPath, dbPath)

			out := &collector{}
			rs := startStream(input, nil, out.consume)
			Eventually(func() []any { return out.field("id") }).WithTimeout(5 * time.Second).
				Should(Equal([]any{int64(1), int64(2)}))
			Eventually(func() string { return readCursorFile(cursorPath) }).WithTimeout(5 * time.Second).Should(Equal("2"))
			rs.stop()

			_, err = db.Exec(`INSERT INTO orders (customer, quantity) VALUES ('Gamma', 7)`)
			Expect(err).NotTo(HaveOccurred())

			out = &collector{}
			rs = startStream(input, nil, out.consume)
			Eventually(func() []any { return out.field("id") }).WithTimeout(5 * time.Second).
				Should(Equal([]any{int64(3)}))
			Consistently(func() []any { return out.field("id") }).WithTimeout(300 * time.Millisecond).
				Should(Equal([]any{int64(3)}))
			Eventually(func() string { return readCursorFile(cursorPath) }).WithTimeout(5 * time.Second).Should(Equal("3"))
			rs.stop()
		})
	})

	Describe("delivery", func() {
		BeforeEach(func() {
			Expect(os.WriteFile(csvPath, []byte(csvHeader+
				"1001,Acme,5,2026-01-15 10:00:00\n"+
				"1002,Beta,3,2026-01-15 11:00:00\n"), 0o644)).To(Succeed())
		})

		It("sends the batch again once when the process is killed between delivery and the cursor write", func() {
			ctx := context.Background()

			in := newTestInput(inputBody(csvInput(csvPath, cursorPath)))
			batch, _, err := in.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(orderIDs(batch)).To(Equal([]string{"1001", "1002"}))
			// Killed: the output delivered the batch, the acknowledgement never ran.
			Expect(in.Close(ctx)).To(Succeed())
			Expect(readCursorFile(cursorPath)).To(BeEmpty())

			in = newTestInput(inputBody(csvInput(csvPath, cursorPath)))
			batch, ack, err := in.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(orderIDs(batch)).To(Equal([]string{"1001", "1002"}))
			Expect(ack(ctx, nil)).To(Succeed())
			Expect(in.Close(ctx)).To(Succeed())
			Expect(readCursorFile(cursorPath)).NotTo(BeEmpty())

			in = newTestInput(inputBody(csvInput(csvPath, cursorPath)))
			short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			_, _, err = in.ReadBatch(short)
			Expect(err).To(MatchError(context.DeadlineExceeded))
			Expect(in.Close(ctx)).To(Succeed())
		})

		It("keeps one batch in flight and leaves the cursor when a batch is rejected", func() {
			ctx := context.Background()
			in := newTestInput(inputBody(csvInput(csvPath, cursorPath)))
			DeferCleanup(in.Close, ctx)

			batch, ack, err := in.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(orderIDs(batch)).To(Equal([]string{"1001", "1002"}))

			By("not polling again while the batch is unacknowledged")
			appendFile(csvPath, "1003,Gamma,7,2026-01-15 12:00:00\n")
			short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			_, _, err = in.ReadBatch(short)
			Expect(err).To(MatchError(context.DeadlineExceeded))

			By("reading the same rows again after a rejection")
			Expect(ack(ctx, errors.New("rejected"))).To(Succeed())
			Expect(readCursorFile(cursorPath)).To(BeEmpty())
			batch, ack, err = in.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(orderIDs(batch)).To(Equal([]string{"1001", "1002", "1003"}))

			By("moving on after the acknowledgement")
			Expect(ack(ctx, nil)).To(Succeed())
			appendFile(csvPath, "1004,Delta,1,2026-01-15 13:00:00\n")
			batch, _, err = in.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(orderIDs(batch)).To(Equal([]string{"1004"}))
		})

		It("sends a batch that was in flight at stop again after the restart", func() {
			delivered := make(chan struct{})
			var once sync.Once
			rs := startStream(csvInput(csvPath, cursorPath), nil, func(ctx context.Context, _ service.MessageBatch) error {
				once.Do(func() { close(delivered) })
				<-ctx.Done()
				return ctx.Err()
			})
			Eventually(delivered).WithTimeout(5 * time.Second).Should(BeClosed())
			_ = rs.stream.StopWithin(time.Second)
			Eventually(rs.done).WithTimeout(5 * time.Second).Should(Receive())
			Expect(readCursorFile(cursorPath)).To(BeEmpty())

			out := &collector{}
			rs = startStream(csvInput(csvPath, cursorPath), nil, out.consume)
			Eventually(func() []any { return out.field("order_id") }).WithTimeout(5 * time.Second).
				Should(Equal([]any{"1001", "1002"}))
			Consistently(func() []any { return out.field("order_id") }).WithTimeout(300 * time.Millisecond).
				Should(Equal([]any{"1001", "1002"}))
			rs.stop()
		})
	})

	Describe("configuration", func() {
		build := func(yaml string) error {
			conf, err := ConfigSpec.ParseYAML(yaml, service.GlobalEnvironment())
			if err != nil {
				return err
			}
			_, err = newCursorInput(conf, service.MockResources())
			return err
		}
		const valid = `
cursor_path: /tmp/unused.json
initial: '0'
advance: root = this.id
interval: 1s
read:
  - mapping: root = deleted()
`

		It("accepts a valid configuration", func() {
			Expect(build(valid)).To(Succeed())
		})

		It("rejects an interval below 100ms (ENG-9559)", func() {
			for _, interval := range []string{"0s", "-5s", "1ns", "99ms"} {
				err := build(strings.Replace(valid, "interval: 1s", "interval: "+interval, 1))
				Expect(err).To(MatchError(ContainSubstring("interval")), interval)
			}
			Expect(build(strings.Replace(valid, "interval: 1s", "interval: 100ms", 1))).To(Succeed())
		})

		It("rejects a missing initial (ENG-9560)", func() {
			Expect(build(strings.Replace(valid, "initial: '0'\n", "", 1))).
				To(MatchError(ContainSubstring("initial")))
			Expect(build(strings.Replace(valid, "initial: '0'", "initial: 'null'", 1))).To(Succeed())
		})

		It("rejects a missing or empty read (ENG-9559)", func() {
			Expect(build(strings.Replace(valid, "read:\n  - mapping: root = deleted()\n", "", 1))).
				To(MatchError(ContainSubstring("read")))
			Expect(build(strings.Replace(valid, "read:\n  - mapping: root = deleted()\n", "read: []\n", 1))).
				To(MatchError(ContainSubstring("read")))
		})
	})

	Describe("advance", func() {
		pollWith := func(row string, advance string) (any, error) {
			GinkgoHelper()
			in := newTestInput(fmt.Sprintf(`
cursor_path: %s
initial: '""'
advance: %q
read:
  - mapping: 'root = %s'
`, cursorPath, advance, row))
			DeferCleanup(in.Close, context.Background())
			_, next, err := in.poll(context.Background(), in.cursor)
			return next, err
		}

		It("keeps a string as the same string (ENG-9556)", func() {
			for _, v := range []string{
				"2026-01-15T10:00:00Z",
				"2026-01-15 10:00:00",
				"ORD-0001",
				"3f2b8c1e-0000-4000-8000-000000000001",
				"0x00000000000007D1",
				"12345678901234567890",
				"00123",
				"true",
				"null",
			} {
				next, err := pollWith(fmt.Sprintf(`{"v": %q}`, v), "root = this.v")
				Expect(err).NotTo(HaveOccurred(), v)
				Expect(next).To(Equal(v), v)

				Expect(writeCursor(cursorPath, next)).To(Succeed())
				data, err := os.ReadFile(cursorPath)
				Expect(err).NotTo(HaveOccurred())
				back, err := decodeCursor(data)
				Expect(err).NotTo(HaveOccurred())
				Expect(back).To(Equal(v), v)
			}
		})

		It("keeps numbers, objects and arrays", func() {
			next, err := pollWith(`{"id": 9007199254740993}`, "root = this.id")
			Expect(err).NotTo(HaveOccurred())
			Expect(next).To(Equal(int64(9007199254740993)))

			next, err = pollWith(`{"ts": "2026-01-15T10:00:00Z", "id": 7}`, `root = {"ts": this.ts, "id": this.id}`)
			Expect(err).NotTo(HaveOccurred())
			Expect(next).To(Equal(map[string]any{"ts": "2026-01-15T10:00:00Z", "id": int64(7)}))
		})

		It("fails the poll for bytes that are not text", func() {
			_, err := pollWith(`{"v": "ff00"}`, `root = this.v.decode("hex")`)
			Expect(err).To(MatchError(ContainSubstring("not text")))
		})
	})

	Describe("the saved cursor", func() {
		It("keeps integers above 2^53 and objects unchanged across a write and a read", func() {
			for _, raw := range []string{`9007199254740993`, `{"id":9007199254740993,"ts":"2026-01-15T10:00:00.123456Z"}`, `"abc"`} {
				v, err := decodeCursor([]byte(raw))
				Expect(err).NotTo(HaveOccurred())
				Expect(writeCursor(cursorPath, v)).To(Succeed())
				Expect(readCursorFile(cursorPath)).To(Equal(raw))
			}
			v, err := decodeCursor([]byte(`9007199254740993`))
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal(int64(9007199254740993)))
		})

		Describe("without cursor_path", func() {
			BeforeEach(func() {
				old := defaultCursorDir
				defaultCursorDir = filepath.Join(dir, "default")
				DeferCleanup(func() { defaultCursorDir = old })
			})

			pathFor := func(yaml string) string {
				GinkgoHelper()
				conf, err := ConfigSpec.ParseYAML(yaml, service.GlobalEnvironment())
				Expect(err).NotTo(HaveOccurred())
				in, err := newCursorInput(conf, service.MockResources())
				Expect(err).NotTo(HaveOccurred())
				return in.cursorPath
			}
			base := `
advance: root = this.id
initial: '0'
interval: 5s
read:
  - mapping: root = deleted()
`

			It("saves the cursor under the default folder, in a file named after read, advance and initial", func() {
				p := pathFor(base)
				Expect(filepath.Dir(p)).To(Equal(defaultCursorDir))
				Expect(filepath.Base(p)).To(MatchRegexp(`^cursor-[0-9a-f]{16}\.json$`))

				By("keeping the file when only interval changes")
				Expect(pathFor(strings.Replace(base, "interval: 5s", "interval: 1s", 1))).To(Equal(p))

				By("using a new file when read, advance or initial changes")
				Expect(pathFor(strings.Replace(base, "root = deleted()", "root = []", 1))).NotTo(Equal(p))
				Expect(pathFor(strings.Replace(base, "root = this.id", "root = this.ts", 1))).NotTo(Equal(p))
				Expect(pathFor(strings.Replace(base, "initial: '0'", "initial: '100'", 1))).NotTo(Equal(p))
			})

			It("keeps the file name when only the layout of the configuration changes (ENG-9557)", func() {
				const quickStart = `
initial: '0'
advance: root = this.id
read:
  - sql_raw:
      driver: sqlite
      dsn: file:/nonexistent/erp.db
      query: SELECT id FROM orders WHERE id > $1 ORDER BY id LIMIT 1000
      args_mapping: root = [ @cursor ]
  - unarchive:
      format: json_array
`
				p := pathFor(quickStart)

				By("adding a line above read, as umh-core does when interval is added")
				Expect(pathFor(strings.Replace(quickStart, "advance: root = this.id\n", "advance: root = this.id\ninterval: 30s\n", 1))).To(Equal(p))
				By("adding a comment inside read")
				Expect(pathFor(strings.Replace(quickStart, "  - unarchive:\n", "  # one message per row\n  - unarchive:\n", 1))).To(Equal(p))
				By("writing the keys of sql_raw in another order")
				Expect(pathFor(strings.Replace(quickStart,
					"      driver: sqlite\n      dsn: file:/nonexistent/erp.db\n",
					"      dsn: file:/nonexistent/erp.db\n      driver: sqlite\n", 1))).To(Equal(p))
				By("writing a processor in flow style")
				Expect(pathFor(strings.Replace(quickStart, "  - unarchive:\n      format: json_array\n", "  - unarchive: {format: json_array}\n", 1))).To(Equal(p))
				By("indenting read differently")
				Expect(pathFor(strings.ReplaceAll(quickStart, "\n  ", "\n    "))).To(Equal(p))
				By("writing initial as the same JSON with other spacing")
				Expect(pathFor(strings.Replace(quickStart, "initial: '0'", "initial: ' 0 '", 1))).To(Equal(p))

				By("still using a new file when the query changes")
				Expect(pathFor(strings.Replace(quickStart, "LIMIT 1000", "LIMIT 500", 1))).NotTo(Equal(p))
			})

			It("delivers and saves the cursor in the default file", func() {
				Expect(os.WriteFile(csvPath, []byte(csvHeader+"1001,Acme,5,2026-01-15 10:00:00\n"), 0o644)).To(Succeed())
				input := strings.Replace(csvInput(csvPath, cursorPath), "  cursor_path: "+cursorPath+"\n", "", 1)
				Expect(input).NotTo(ContainSubstring("cursor_path"))

				out := &collector{}
				rs := startStream(input, nil, out.consume)
				Eventually(func() []any { return out.field("order_id") }).WithTimeout(5 * time.Second).
					Should(Equal([]any{"1001"}))
				Eventually(func() []string {
					files, _ := filepath.Glob(filepath.Join(defaultCursorDir, "cursor-*.json"))
					return files
				}).WithTimeout(5 * time.Second).Should(HaveLen(1))
				rs.stop()
				Expect(readCursorFile(cursorPath)).To(BeEmpty())
			})
		})

		It("leaves no temp file behind", func() {
			Expect(writeCursor(cursorPath, int64(1))).To(Succeed())
			entries, err := os.ReadDir(filepath.Dir(cursorPath))
			Expect(err).NotTo(HaveOccurred())
			Expect(entries).To(HaveLen(1))
		})
	})
})
