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

package csv_poll_plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
)

func TestCSVPoll(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "CSV Poll Suite")
}

var _ = Describe("csv_poll", func() {
	var dir string

	// path returns a file in the test's folder.
	path := func(name string) string { return filepath.Join(dir, name) }
	write := func(name string, content string) {
		GinkgoHelper()
		Expect(os.WriteFile(path(name), []byte(content), 0o644)).To(Succeed())
	}
	add := func(name string, content string) {
		GinkgoHelper()
		f, err := os.OpenFile(path(name), os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o644)
		Expect(err).NotTo(HaveOccurred())
		_, err = f.WriteString(content)
		Expect(err).NotTo(HaveOccurred())
		Expect(f.Close()).To(Succeed())
	}
	rename := func(from string, to string) {
		GinkgoHelper()
		Expect(os.Rename(path(from), path(to))).To(Succeed())
	}

	build := func(config string, opts ...service.MockResourcesOptFn) (*csvPoll, error) {
		conf, err := ConfigSpec.ParseYAML(strings.ReplaceAll(config, "DIR", dir), nil)
		if err != nil {
			return nil, err
		}
		return newCSVPoll(conf, service.MockResources(opts...))
	}
	// start is what happens when a flow starts. Each call is a new process.
	start := func(config string, opts ...service.MockResourcesOptFn) *csvPoll {
		GinkgoHelper()
		in, err := build("poll_interval: 100ms\n"+config, opts...)
		Expect(err).NotTo(HaveOccurred())
		Expect(in.Connect(context.Background())).To(Succeed())
		return in
	}
	next := func(in *csvPoll) (service.MessageBatch, service.AckFunc) {
		GinkgoHelper()
		ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
		defer cancel()
		batch, ack, err := in.ReadBatch(ctx)
		if err != nil {
			Expect(err).To(MatchError(context.DeadlineExceeded))
		}
		return batch, ack
	}
	text := func(batch service.MessageBatch) []string {
		GinkgoHelper()
		var rows []string
		for _, m := range batch {
			b, err := m.AsBytes()
			Expect(err).NotTo(HaveOccurred())
			rows = append(rows, string(b))
		}
		return rows
	}
	// read accepts batches until nothing new comes, and returns their rows.
	read := func(in *csvPoll) []string {
		GinkgoHelper()
		var rows []string
		for {
			batch, ack := next(in)
			if batch == nil {
				return rows
			}
			rows = append(rows, text(batch)...)
			Expect(ack(context.Background(), nil)).To(Succeed())
		}
	}

	BeforeEach(func() {
		dir = GinkgoT().TempDir()
		savedDir, savedQuote, savedRewrite := cursorDir, openQuoteWait, rewriteWait
		cursorDir = filepath.Join(dir, "cursors")
		DeferCleanup(func() { cursorDir, openQuoteWait, rewriteWait = savedDir, savedQuote, savedRewrite })
	})

	const orders = "paths: [ DIR/orders.csv ]\n"

	Describe("appended rows", func() {
		It("sends each row once, holds back a half-written one, and continues after a restart", func() {
			write("orders.csv", "id,customer\n1,\"Acme, Inc.\"\n2,Beta\n")
			in := start(orders)
			Expect(read(in)).To(Equal([]string{`{"customer":"Acme, Inc.","id":"1"}`, `{"customer":"Beta","id":"2"}`}))

			add("orders.csv", "3,Gam")
			Expect(read(in)).To(BeEmpty())
			add("orders.csv", "ma\n")
			Expect(read(in)).To(Equal([]string{`{"customer":"Gamma","id":"3"}`}))

			in = start(orders)
			Expect(read(in)).To(BeEmpty())
			add("orders.csv", "4,Delta\n")
			Expect(read(in)).To(Equal([]string{`{"customer":"Delta","id":"4"}`}))
		})

		It("sends only the batch in flight again after a crash", func() {
			write("orders.csv", "id\n1\n2\n3\n4\n")
			in := start(orders + "batch_count: 2\n")
			batch, ack := next(in)
			Expect(text(batch)).To(Equal([]string{`{"id":"1"}`, `{"id":"2"}`}))
			Expect(ack(context.Background(), nil)).To(Succeed())
			batch, _ = next(in)
			Expect(text(batch)).To(Equal([]string{`{"id":"3"}`, `{"id":"4"}`}))

			Expect(read(start(orders))).To(Equal([]string{`{"id":"3"}`, `{"id":"4"}`}))
		})

		It("reads a large file in batches, without a gap where a read ends", func() {
			var content strings.Builder
			content.WriteString("id,text\n")
			for i := range 100_000 {
				fmt.Fprintf(&content, "%d,\"line one\nline two of %d\"\n", i, i)
			}
			write("orders.csv", content.String())
			in := start(orders)
			rows := 0
			for {
				batch, ack := next(in)
				if batch == nil {
					break
				}
				Expect(len(batch)).To(BeNumerically("<=", 1000))
				Expect(text(batch)[0]).To(ContainSubstring(fmt.Sprintf(`"id":"%d"`, rows)))
				rows += len(batch)
				Expect(ack(context.Background(), nil)).To(Succeed())
			}
			Expect(rows).To(Equal(100_000))
		})

		It("sends a last row without a line break after last_row_wait", func() {
			write("orders.csv", "id\n1\n2")
			in := start(orders + "last_row_wait: 600ms\n")
			Expect(read(in)).To(Equal([]string{`{"id":"1"}`}))
			time.Sleep(600 * time.Millisecond)
			Expect(read(in)).To(Equal([]string{`{"id":"2"}`}))
			add("orders.csv", "\n3\n")
			Expect(read(in)).To(Equal([]string{`{"id":"3"}`}))
		})

		// Programs that write through a buffer leave a part of a row in the file
		// until the next part of the buffer is written.
		It("sends the complete row when a last row went on after last_row_wait", func() {
			write("orders.csv", "id,qty\n1,5\n2,1")
			in := start(orders + "last_row_wait: 100ms\n")
			Expect(read(in)).To(Equal([]string{`{"id":"1","qty":"5"}`, `{"id":"2","qty":"1"}`}))
			add("orders.csv", "7\n3,8\n")
			Expect(read(in)).To(Equal([]string{`{"id":"2","qty":"17"}`, `{"id":"3","qty":"8"}`}))
		})

		It("keeps a last row that is too short until its line is complete", func() {
			write("orders.csv", "id,qty\n1,5\n2")
			in := start(orders + "last_row_wait: 100ms\n")
			Expect(read(in)).To(Equal([]string{`{"id":"1","qty":"5"}`}))
			Expect(in.reported).To(HaveKey(ContainSubstring("line 3 of " + path("orders.csv") + " is not sent")))
			add("orders.csv", ",6\n")
			Expect(read(in)).To(Equal([]string{`{"id":"2","qty":"6"}`}))
		})

		It("sends a last row without a line break once, also after a restart", func() {
			write("orders.csv", "id\n1\n2")
			config := orders + "last_row_wait: 100ms\n"
			Expect(read(start(config))).To(HaveLen(2))
			in := start(config)
			Expect(read(in)).To(BeEmpty())
			add("orders.csv", "\r\n3\r\n")
			Expect(read(in)).To(Equal([]string{`{"id":"3"}`}))
		})

		It("reads on where a total at the end of the file moves down", func() {
			write("orders.csv", "id,qty\n1,5\nTotal,5\n")
			in := start(orders)
			Expect(read(in)).To(HaveLen(2))
			write("orders.csv", "id,qty\n1,5\n2,6\nTotal,11\n")
			Expect(read(in)).To(Equal([]string{`{"id":"2","qty":"6"}`, `{"id":"Total","qty":"11"}`}))
		})

		It("keeps the rows while the output rejects them", func() {
			write("orders.csv", "id\n1\n2\n")
			var mu sync.Mutex
			attempts := 0
			var delivered []string
			sb := service.NewStreamBuilder()
			Expect(sb.SetLoggerYAML("level: none")).To(Succeed())
			Expect(sb.AddInputYAML(fmt.Sprintf("csv_poll:\n  paths: [ %s ]\n  poll_interval: 100ms\n", path("orders.csv")))).To(Succeed())
			Expect(sb.AddBatchConsumerFunc(func(_ context.Context, batch service.MessageBatch) error {
				mu.Lock()
				defer mu.Unlock()
				if attempts++; attempts < 3 {
					return errors.New("output unavailable")
				}
				for _, m := range batch {
					b, _ := m.AsBytes()
					delivered = append(delivered, string(b))
				}
				return nil
			})).To(Succeed())
			stream, err := sb.Build()
			Expect(err).NotTo(HaveOccurred())
			go func() { _ = stream.Run(context.Background()) }()
			Eventually(func() []string { mu.Lock(); defer mu.Unlock(); return delivered }, 5*time.Second).
				Should(Equal([]string{`{"id":"1"}`, `{"id":"2"}`}))
			Expect(stream.StopWithin(5 * time.Second)).To(Succeed())
			Expect(read(start(orders))).To(BeEmpty())
		})
	})

	Describe("bad rows", func() {
		It("drops only the bad row, also when its open quote takes in the next ones", func() {
			write("orders.csv", "id,customer,qty\n1,Acme,5\n2,Beta\n3,24\" Monitor,1\n4,\"Gamma,1\n5,Delta,2\n6,\"Eps, Inc.\",3\n")
			Expect(read(start(orders))).To(Equal([]string{
				`{"customer":"Acme","id":"1","qty":"5"}`,
				`{"customer":"Delta","id":"5","qty":"2"}`,
				`{"customer":"Eps, Inc.","id":"6","qty":"3"}`,
			}))
		})

		It("gives up on a quote that is never closed while the file keeps growing", func() {
			write("orders.csv", "id,customer\n1,\"Acme\n")
			in := start(orders + "last_row_wait: 500ms\n")
			var rows []string
			for i := range 4 {
				add("orders.csv", fmt.Sprintf("%d,Beta\n", i+2))
				rows = append(rows, read(in)...)
			}
			Expect(rows).To(HaveLen(4))
		})

		It("gives up on an open quote also if last_row_wait is 0s", func() {
			openQuoteWait = 100 * time.Millisecond
			write("orders.csv", "id,customer\n1,Acme\n2,\"Beta\n3,Gamma\n")
			Expect(read(start(orders + "last_row_wait: 0s\n"))).To(Equal([]string{
				`{"customer":"Acme","id":"1"}`, `{"customer":"Gamma","id":"3"}`,
			}))
		})

		It("does not read a file whose first line is not the header, so that no row is lost once that is fixed", func() {
			write("orders.csv", "Orders of plant 1\nMade on 23.12.2026\nid;qty\n1;5\n2;6\n")
			in := start(orders + "delimiter: ';'\n")
			Expect(read(in)).To(BeEmpty())
			Expect(in.reported).To(HaveKey(ContainSubstring(`is "Orders of plant 1" its header row?`)))
			Expect(read(start(orders + "delimiter: ';'\nparse_header_row: false\n"))).To(HaveLen(5))
		})

		It("does not ask about the header row if the files have none", func() {
			write("orders.csv", "1,3\" pipe\n2,4\" pipe\n3,nut\n")
			in := start(orders + "parse_header_row: false\n")
			Expect(read(in)).To(BeEmpty())
			Expect(in.reported).To(HaveKey(HaveSuffix("(see lazy_quotes)")))
		})

		It("stops at a bad row until it is fixed", func() {
			write("orders.csv", "id,qty\n1,5\n2\n3,7\n")
			in := start(orders + "on_bad_row: stop\n")
			Expect(read(in)).To(Equal([]string{`{"id":"1","qty":"5"}`}))
			write("orders.csv", "id,qty\n1,5\n2,6\n3,7\n")
			Expect(read(in)).To(Equal([]string{`{"id":"2","qty":"6"}`, `{"id":"3","qty":"7"}`}))
		})
	})

	Describe("formats", func() {
		It("reads a German Excel export: semicolons, Windows-1252, CRLF and a repeated header", func() {
			write("orders.csv", "Nr;Gr\xf6\xdfe\r\n1;gro\xdf\r\n")
			in := start(orders + "delimiter: ';'\nencoding: windows-1252\n")
			Expect(read(in)).To(Equal([]string{`{"Größe":"groß","Nr":"1"}`}))
			add("orders.csv", "Nr;Gr\xf6\xdfe\r\n2;M\xfcller\r\n")
			Expect(read(in)).To(Equal([]string{`{"Größe":"Müller","Nr":"2"}`}))
		})

		It("skips a byte order mark and keeps columns with the same name apart", func() {
			write("orders.csv", "\xEF\xBB\xBF\"id\",unit,unit\n1,kg,m\n")
			batch, _ := next(start(orders))
			Expect(text(batch)).To(Equal([]string{`{"id":"1","unit":"kg","unit_2":"m"}`}))
			header, _ := batch[0].MetaGetMut("header")
			Expect(header).To(Equal([]any{"id", "unit", "unit_2"}))
			line, _ := batch[0].MetaGet("line")
			Expect(line).To(Equal("2"))
		})

		It("sends arrays without a header row", func() {
			write("orders.csv", "1,a\n2\n")
			Expect(read(start(orders + "parse_header_row: false\n"))).To(Equal([]string{`["1","a"]`, `["2"]`}))
		})

		DescribeTable("says why a file is not read",
			func(content string, message string) {
				openQuoteWait = 100 * time.Millisecond
				write("orders.csv", content)
				in := start(orders)
				Expect(read(in)).To(BeEmpty())
				Expect(in.reported).To(HaveKey(ContainSubstring(message)))
			},
			Entry(nil, "\x1F\x8B\x08\x00abc\nabc\n", "compressed"),
			Entry(nil, "PK\x03\x04abc\nabc\n", "Excel workbook"),
			Entry(nil, "\xFF\xFEi\x00d\x00\n\x00", "UTF-16"),
			Entry(nil, "id\r1\r2\r", "its header row has no line break"),
		)

		It("warns when a file has other columns than the one before", func() {
			write("orders.csv", "id\n1\n2\n")
			in := start(orders)
			Expect(read(in)).To(HaveLen(2))
			write("orders.csv", "3\n4\n") // emptied by a rotation, and the program does not write the header again
			Expect(read(in)).To(HaveLen(1))
			Expect(in.reported).To(HaveKey(ContainSubstring(`are ["3"], but in the file before they were ["id"]`)))
		})

		It("sends nothing with the wrong delimiter, so that no row is lost once it is fixed", func() {
			write("orders.csv", "id;qty\n1;5\n")
			Expect(read(start(orders))).To(BeEmpty())
			Expect(read(start(orders + "delimiter: ';'\n"))).To(Equal([]string{`{"id":"1","qty":"5"}`}))
		})
	})

	Describe("replaced files", func() {
		const old = "id\n1\n2\n3\n"

		DescribeTable("reads the new content from the start",
			func(content string, expected ...string) {
				write("orders.csv", old)
				in := start(orders)
				Expect(read(in)).To(HaveLen(3))
				write("orders.csv", content)
				Expect(read(in)).To(Equal(expected))
			},
			Entry("shorter", "id\n7\n", `{"id":"7"}`),
			Entry("the same length", "id\n7\n8\n9\n", `{"id":"7"}`, `{"id":"8"}`, `{"id":"9"}`),
			Entry("longer", "id\n77\n88\n99\n", `{"id":"77"}`, `{"id":"88"}`, `{"id":"99"}`),
		)

		It("sends only later rows with skip_to_end, and nothing with stop", func() {
			for onReplaced, expected := range map[string][]string{"skip_to_end": {`{"id":"9"}`}, "stop": nil} {
				write("orders.csv", old)
				config := orders + "cursor: { key: " + onReplaced + ", on_replaced: " + onReplaced + " }\n"
				in := start(config)
				Expect(read(in)).To(HaveLen(3))
				write("orders.csv", "id\n7\n8\n")
				Expect(read(in)).To(BeEmpty())
				add("orders.csv", "9\n")
				Expect(read(in)).To(Equal(expected), onReplaced)
			}
		})

		It("continues in a file that was written again through a temporary file", func() {
			write("orders.csv", old)
			in := start(orders)
			Expect(read(in)).To(HaveLen(3))
			write("tmp", old+"4\n")
			rename("tmp", "orders.csv")
			Expect(read(in)).To(Equal([]string{`{"id":"4"}`}))
		})

		It("does not send everything again when a poll sees the file while it is rewritten", func() {
			write("orders.csv", old)
			in := start(orders)
			Expect(read(in)).To(HaveLen(3))
			write("orders.csv", "")
			in.turns = in.scan(context.Background())
			write("orders.csv", old+"4\n")
			Expect(read(in)).To(Equal([]string{`{"id":"4"}`}))
		})

		It("waits for a program that writes the file again slowly", func() {
			write("orders.csv", old)
			in := start(orders)
			Expect(read(in)).To(HaveLen(3))
			for _, content := range []string{"", "id\n", "id\n1\n2", old[:len(old)-1]} {
				write("orders.csv", content)
				Expect(read(in)).To(BeEmpty(), content)
			}
			write("orders.csv", old+"4\n")
			Expect(read(in)).To(Equal([]string{`{"id":"4"}`}))
		})

		It("waits for Windows to copy a longer file over the old one", func() {
			write("orders.csv", old)
			in := start(orders)
			Expect(read(in)).To(HaveLen(3))
			full := old + "4\n5\n"
			for _, written := range []int{0, 2, 6, len(old), len(old) + 1} {
				write("orders.csv", full[:written]+strings.Repeat("\x00", len(full)-written))
				Expect(read(in)).To(BeEmpty(), "%d bytes written", written)
			}
			write("orders.csv", full)
			Expect(read(in)).To(Equal([]string{`{"id":"4"}`, `{"id":"5"}`}))
		})

		It("reads a file from the start if it stays shorter than before", func() {
			rewriteWait = 500 * time.Millisecond
			write("orders.csv", old)
			in := start(orders)
			Expect(read(in)).To(HaveLen(3))
			write("orders.csv", "id\n1\n")
			Expect(read(in)).To(BeEmpty())
			time.Sleep(rewriteWait)
			Expect(read(in)).To(Equal([]string{`{"id":"1"}`}))
		})

		It("sends every state of a file that is overwritten once per poll", func() {
			write("m1.csv", "state\nrunning\n")
			in := start("paths: [ DIR/*.csv ]\n")
			Expect(read(in)).To(HaveLen(1))
			for _, state := range []string{"idle", "running", "stopped"} {
				write("m1.csv", "state\n"+state+"\n")
				in.turns = in.scan(context.Background())
				batch, cur := in.nextBatch(context.Background())
				Expect(text(batch)).To(Equal([]string{`{"state":"` + state + `"}`}))
				in.advance(context.Background(), cur)
			}
			Expect(in.reported).To(BeEmpty())
		})

		It("does not take two machines that swap their states for renamed files", func() {
			write("m1.csv", "state\nrun\n")
			write("m2.csv", "state\noff\n")
			in := start("paths: [ DIR/*.csv ]\n")
			Expect(read(in)).To(HaveLen(2))
			time.Sleep(20 * time.Millisecond) // so that the time of the files changes
			write("m1.csv", "state\noff\n")
			write("m2.csv", "state\nrun\n")
			Expect(read(in)).To(Equal([]string{`{"state":"off"}`, `{"state":"run"}`}))
		})

		It("follows a file that grew before it was renamed, also back to its old name", func() {
			write("orders_tmp.csv", old)
			in := start("paths: [ DIR/orders*.csv ]\n")
			Expect(read(in)).To(HaveLen(3))
			add("orders_tmp.csv", "4\n")
			rename("orders_tmp.csv", "orders_1.csv")
			Expect(read(in)).To(Equal([]string{`{"id":"4"}`}))
			rename("orders_1.csv", "orders_tmp.csv")
			Expect(read(in)).To(BeEmpty())
		})

		It("follows a rotation through several names, with unread rows", func() {
			config := "paths: [ DIR/orders.csv, DIR/orders-*.csv ]\n"
			write("orders-1.csv", "id\n1\n")
			write("orders.csv", "id\n2\n")
			in := start(config)
			Expect(read(in)).To(HaveLen(2))
			add("orders.csv", "3\n")
			rename("orders-1.csv", "orders-2.csv")
			rename("orders.csv", "orders-1.csv")
			write("orders.csv", "id\n4\n")
			Expect(read(in)).To(ConsistOf(`{"id":"3"}`, `{"id":"4"}`))
			Expect(read(start(config))).To(BeEmpty())
		})

		It("follows a renamed file while the old name does not exist yet", func() {
			write("orders.csv", old)
			in := start("paths: [ DIR/orders*.csv ]\n")
			Expect(read(in)).To(HaveLen(3))
			rename("orders.csv", "orders-1.csv")
			Expect(read(in)).To(BeEmpty())
			write("orders.csv", "id\n9\n")
			Expect(read(in)).To(Equal([]string{`{"id":"9"}`}))
		})
	})

	Describe("zero bytes", func() {
		It("waits for the rest of a file that Windows is still copying", func() {
			// Windows gives the file its full size first, so what is missing reads as zeros.
			var content strings.Builder
			content.WriteString("id\n")
			var expected []string
			for i := range 400_000 {
				fmt.Fprintf(&content, "%d\n", 1_000_000+i)
				expected = append(expected, fmt.Sprintf(`{"id":"%d"}`, 1_000_000+i))
			}
			full := content.String()
			half := len(full)/2 + 2 // in the middle of a row
			write("orders.csv", full[:half]+strings.Repeat("\x00", len(full)-half))
			in := start(orders + "batch_count: 100000\nlast_row_wait: 100ms\n")
			rows := read(in)
			Expect(rows).NotTo(BeEmpty())
			Expect(read(in)).To(BeEmpty())
			write("orders.csv", full)
			Expect(slices.Equal(append(rows, read(in)...), expected)).To(BeTrue())
		})

		It("skips the ones that a power cut leaves, and keeps the ones that pad a value", func() {
			write("orders.csv", "id,name\n1,ab\x00\x00\n\x00\x00\x00\x00")
			in := start(orders)
			Expect(read(in)).To(Equal([]string{`{"id":"1","name":"ab\u0000\u0000"}`}))
			add("orders.csv", "2,cd\n")
			Expect(read(in)).To(Equal([]string{`{"id":"2","name":"cd"}`}))
		})
	})

	Describe("several files", func() {
		It("reads each file once, picks up new ones, and does not let a growing one block the others", func() {
			write("b.csv", "id\nb1\n")
			write("a.csv", "id\na1\n")
			in := start("paths: [ DIR/b.csv, DIR/*.csv ]\nbatch_count: 1\n")
			batch, ack := next(in)
			Expect(text(batch)).To(Equal([]string{`{"id":"b1"}`}))
			add("b.csv", "b2\n")
			Expect(ack(context.Background(), nil)).To(Succeed())
			write("c.csv", "id\nc1\n")
			Expect(read(in)).To(Equal([]string{`{"id":"a1"}`, `{"id":"b2"}`, `{"id":"c1"}`}))
		})

		It("reads a new file in the same round in which another one has other rows", func() {
			write("a.csv", "id\na1\na2\n")
			in := start("paths: [ DIR/*.csv ]\n")
			Expect(read(in)).To(HaveLen(2))
			write("a.csv", "id\na3\na4\n")
			write("b.csv", "id\nb1\n")
			Expect(in.scan(context.Background())).To(Equal([]turn{{path: path("b.csv"), limit: 6}}))
		})

		It("reports a file that is deleted before it was read", func() {
			write("orders.csv", "id\n1\n2\n")
			in := start(orders + "batch_count: 1\n")
			_, ack := next(in)
			Expect(os.Remove(path("orders.csv"))).To(Succeed())
			Expect(ack(context.Background(), nil)).To(Succeed())
			Expect(read(in)).To(BeEmpty())
			Expect(in.reported).To(HaveKey(ContainSubstring("is gone, and its last 2 bytes were not read")))
		})

		It("keeps the cursor of a file that is missing for a while, and when paths change", func() {
			write("orders.csv", "id\n1\n")
			in := start(orders)
			Expect(read(in)).To(HaveLen(1))
			rename("orders.csv", "away")
			Expect(read(in)).To(BeEmpty())
			rename("away", "orders.csv")
			add("orders.csv", "2\n")
			Expect(read(in)).To(Equal([]string{`{"id":"2"}`}))
			Expect(read(start("paths: [ DIR/*.csv ]\n"))).To(BeEmpty())
		})

		It("sends a new export with the same rows as a deleted one", func() {
			write("export-1.csv", "machine,state\nM1,ok\n")
			in := start("paths: [ DIR/export-*.csv ]\n")
			Expect(read(in)).To(HaveLen(1))
			Expect(os.Remove(path("export-1.csv"))).To(Succeed())
			write("export-2.csv", "machine,state\nM1,ok\n")
			Expect(read(in)).To(HaveLen(1))
		})
	})

	Describe("saved cursors", func() {
		It("keeps them in a cache", func() {
			write("orders.csv", "id\n1\n")
			cache := service.MockResourcesOptAddCache("positions")
			in := start(orders+"cursor: { cache: positions }\n", cache)
			Expect(read(in)).To(HaveLen(1))
			add("orders.csv", "2\n")
			Expect(read(in)).To(Equal([]string{`{"id":"2"}`}))
			Expect(cursorDir).NotTo(BeADirectory())
		})

		It("does not read a file with a damaged cursor", func() {
			write("orders.csv", "id\n1\n")
			in := start(orders)
			Expect(read(in)).To(HaveLen(1))
			Expect(os.WriteFile(cursorFile(in.storageKey(path("orders.csv"))), nil, 0o644)).To(Succeed())
			Expect(read(start(orders))).To(BeEmpty())
		})

		It("reads nothing more while a cursor cannot be saved", func() {
			write("orders.csv", "id\n1\n2\n")
			in := start(orders + "batch_count: 1\n")
			batch, ack := next(in)
			Expect(batch).To(HaveLen(1))
			Expect(os.RemoveAll(cursorDir)).To(Succeed())
			Expect(ack(context.Background(), nil)).To(Succeed())
			Expect(read(in)).To(BeEmpty())
			Expect(os.Mkdir(cursorDir, 0o755)).To(Succeed())
			Expect(read(in)).To(Equal([]string{`{"id":"2"}`}))
		})

		It("notices a second flow on the same file", func() {
			write("orders.csv", "id\n1\n")
			a, b := start(orders), start(orders)
			Expect(read(a)).To(HaveLen(1))
			Expect(read(b)).To(HaveLen(1))
			Expect(b.reported).To(HaveKey(ContainSubstring("give each flow its own cursor.key")))
		})
	})

	DescribeTable("rejects bad settings, naming the field",
		func(config string, message string) {
			_, err := build(config)
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry(nil, "paths: []", "paths"),
		Entry(nil, "paths: [ '' ]", "paths"),
		Entry(nil, orders+"delimiter: '\\t'", "delimiter"),
		Entry(nil, orders+"delimiter: §\nencoding: windows-1252", "delimiter"),
		Entry(nil, orders+"encoding: utf-16", "encoding"),
		Entry(nil, orders+"poll_interval: 0s", "poll_interval"),
		Entry(nil, orders+"last_row_wait: -1s", "last_row_wait"),
		Entry(nil, orders+"batch_count: 0", "batch_count"),
		Entry(nil, orders+"on_bad_row: ignore", "on_bad_row"),
		Entry(nil, orders+"cursor: { on_replaced: ignore }", "cursor.on_replaced"),
		Entry(nil, orders+"cursor: { key: ../x }", "cursor.key"),
		Entry(nil, orders+"cursor: { cache: missing }", "cursor.cache"),
	)
})
