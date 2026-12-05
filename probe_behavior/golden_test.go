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

package probebehavior

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"unicode"
)

// update rewrites the golden file from this run instead of comparing against
// it. Regenerate in the same commit as the change that moves a line, so the
// behavior change is a diff hunk in the pull request that causes it.
var update = flag.Bool("update", false, "rewrite testdata/behavior.golden from this run")

const goldenPath = "testdata/behavior.golden"

var (
	goldenMu   sync.Mutex
	goldenWant = map[string]string{}
	goldenGot  = map[string]result{}
)

// result is what one case produced, and which test produced it.
type result struct {
	test string // t.Name() of the subtest that ran the case
	line string
}

// check compares one case's line against the golden file, or records it under
// -update. Every line of the file is asserted: a line nothing produced is
// caught by TestMain after the run, and a case the file does not know about
// fails here. Neither can pass silently, which is the whole point of keeping
// the file — a gate that only prints is green on a regression.
func check(t *testing.T, name string, line string) {
	t.Helper()
	if name == "" {
		// An empty name would leave the line's second field to whatever
		// follows it, so loadGolden would key the line by "OUT".
		t.Fatalf("case name is empty; the name is this line's key in %s", goldenPath)
	}
	if strings.IndexFunc(name, unicode.IsSpace) >= 0 {
		t.Fatalf("case name %q contains whitespace; the name is this line's key in %s", name, goldenPath)
	}
	goldenMu.Lock()
	prev, seen := goldenGot[name]
	if !seen {
		goldenGot[name] = result{test: t.Name(), line: line}
	}
	want, known := goldenWant[name]
	goldenMu.Unlock()

	if seen {
		// -count and -cpu rerun every test under the same t.Name(), while
		// testing gives a second subtest of the same name in one pass a "#01"
		// suffix, and a case in another top-level test has another prefix. So an
		// equal t.Name() is a repeat of the same case, and anything else reuses
		// the name.
		if prev.test != t.Name() {
			t.Fatalf("case name %q is used twice (%s and %s); names are the keys of %s", name, prev.test, t.Name(), goldenPath)
		}
		if line != prev.line {
			t.Fatalf("case is not deterministic: a repeated run produced another line\nfirst: %s\n then: %s", prev.line, line)
		}
	}
	if *update {
		return
	}
	if !known {
		t.Fatalf("case %q is not in %s\n got: %s\nrecord it with: go test ./probe_behavior/ -update", name, goldenPath, line)
	}
	if line != want {
		t.Errorf("observable behavior changed\nwant: %s\n got: %s", want, line)
	}
}

// TestMain loads the golden file before the cases run and, afterwards, either
// writes it back (-update) or reports the cases that never ran.
func TestMain(m *testing.M) {
	flag.Parse()

	// Both the completeness check and -update need every case to have run. A
	// -run or -skip filter means they would see a partial set, and -list runs
	// no case at all; under -update either would delete the cases that did not
	// run. -shuffle needs no guard: it reorders only the top-level tests, and
	// the pool adjacency the cases observe lies between the stages inside one
	// case.
	whole := flagEmpty("test.run") && flagEmpty("test.skip") && flagEmpty("test.list")
	if *update && !whole {
		fmt.Fprintln(os.Stderr, "-update records every case, so it cannot be combined with -run, -skip or -list")
		os.Exit(2)
	}
	if err := loadGolden(); err != nil && !*update {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	code := m.Run()
	if !whole {
		os.Exit(code)
	}
	switch {
	case *update && code != 0:
		fmt.Fprintf(os.Stderr, "a case failed, so %s was not written\n", goldenPath)
	case *update && len(goldenGot) == 0:
		// The guards above should make this unreachable, but a way to run no
		// case that they miss would otherwise empty the file and pass.
		fmt.Fprintf(os.Stderr, "no case ran, so %s was not written\n", goldenPath)
		code = 1
	case *update:
		if err := writeGolden(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Fprintf(os.Stderr, "wrote %d cases to %s\n", len(goldenGot), goldenPath)
	case code == 0:
		if missing := missingCases(); len(missing) > 0 {
			fmt.Fprintf(os.Stderr, "%d case(s) in %s never ran: %s\nremove them with: go test ./probe_behavior/ -update\n",
				len(missing), goldenPath, strings.Join(missing, ", "))
			code = 1
		}
	}
	os.Exit(code)
}

// flagEmpty reports whether the testing flag name is unset or empty.
func flagEmpty(name string) bool {
	f := flag.Lookup(name)
	return f == nil || f.Value.String() == ""
}

// loadGolden reads the file into goldenWant, keyed by case name. The name is
// the line's second field, which holds because check rejects a name with
// whitespace in it.
func loadGolden() error {
	raw, err := os.ReadFile(goldenPath)
	if err != nil {
		return fmt.Errorf("read %s: %w (create it with: go test ./probe_behavior/ -update)", goldenPath, err)
	}
	for n, line := range strings.Split(strings.TrimRight(string(raw), "\n"), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != "CASE" {
			return fmt.Errorf("%s:%d: not a case line: %q", goldenPath, n+1, line)
		}
		if _, dup := goldenWant[fields[1]]; dup {
			return fmt.Errorf("%s:%d: case %q appears twice", goldenPath, n+1, fields[1])
		}
		goldenWant[fields[1]] = line
	}
	return nil
}

func writeGolden() error {
	names := make([]string, 0, len(goldenGot))
	for name := range goldenGot {
		names = append(names, name)
	}
	sort.Strings(names)

	var b strings.Builder
	for _, name := range names {
		b.WriteString(goldenGot[name].line)
		b.WriteByte('\n')
	}
	if err := os.MkdirAll(filepath.Dir(goldenPath), 0o755); err != nil {
		return fmt.Errorf("create %s: %w", filepath.Dir(goldenPath), err)
	}
	if err := os.WriteFile(goldenPath, []byte(b.String()), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", goldenPath, err)
	}
	return nil
}

// missingCases names the golden lines no case produced — a case deleted or
// renamed without the file being regenerated.
func missingCases() []string {
	var missing []string
	for name := range goldenWant {
		if _, ran := goldenGot[name]; !ran {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	return missing
}
