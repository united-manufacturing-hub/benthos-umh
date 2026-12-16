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

package errclass_test

import (
	"fmt"
	"io"
	"log/slog"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/sirupsen/logrus"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass/errfield"
)

// logfmtLine returns r as Benthos writes it to stdout with logger.format
// logfmt.
//
// shortcut: the formatter settings are copied from internal/log/logrus.go of
// github.com/redpanda-data/benthos/v4 v4.84.0, which this test cannot call;
// compare them again when benthos is updated.
func logfmtLine(r record) string {
	levels := map[slog.Level]logrus.Level{slog.LevelError: logrus.ErrorLevel, slog.LevelWarn: logrus.WarnLevel}
	Expect(levels).To(HaveKey(r.level))

	l := logrus.New()
	l.Out = io.Discard
	e := l.WithFields(logrus.Fields(r.attrs))
	e.Level = levels[r.level]
	e.Message = r.msg
	b, err := (&logrus.TextFormatter{DisableTimestamp: true, QuoteEmptyFields: true}).Format(e)
	Expect(err).NotTo(HaveOccurred())
	return string(b)
}

var _ = Describe("errfield.Parse on the lines a Logger writes", func() {
	DescribeTable("reads back the Kind and owner",
		func(logLine func(*errclass.Logger), want *errclass.Kind) {
			log, recs := capture()
			logLine(log)
			Expect(*recs).To(HaveLen(1))

			kind, owner := errfield.Parse(logfmtLine((*recs)[0]))
			Expect(kind).To(Equal(want.String()))
			Expect(owner).To(Equal(want.Owner()))
		},
		Entry("an error, owner user",
			func(log *errclass.Logger) { log.Error(fmt.Errorf("read: %w", errTimeout)) }, kindTimedOut),
		Entry("a warning, owner umh, with quotes in its message and another field",
			func(log *errclass.Logger) {
				log.With("symbol", "MAIN.x").Warn(kindDataLoss.Errorf("no value for %q", "MAIN.x"))
			}, kindDataLoss),
		Entry("a library record",
			func(log *errclass.Logger) { log.Slog().Warn("socket closed") }, kindClosed),
		Entry("an error from EnrichForLog, which carries the fields already",
			func(log *errclass.Logger) { log.Error(classifier.EnrichForLog(errClosed)) }, kindClosed),
	)

	It("reads back the prefix of an error from EnrichForLog, as Benthos logs it", func() {
		err := classifier.EnrichForLog(fmt.Errorf("connect to %q: %w", "10.0.0.1", errClosed))
		line := logfmtLine(record{
			level: slog.LevelError,
			msg:   "Failed to connect to test: " + err.Error(),
			attrs: map[string]any{"path": "root.input"},
		})

		kind, owner := errfield.Parse(line)
		Expect(kind).To(Equal(kindClosed.String()))
		Expect(owner).To(Equal(kindClosed.Owner()))
	})
})
