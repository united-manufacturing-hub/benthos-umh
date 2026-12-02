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
)

// update rewrites the golden file from this run instead of comparing against
// it. Regenerate in the same commit as the change that moves a line, so the
// behavior change is a diff hunk in the pull request that causes it.
var update = flag.Bool("update", false, "rewrite testdata/behavior.golden from this run")

const goldenPath = "testdata/behavior.golden"

var (
	goldenMu   sync.Mutex
	goldenWant = map[string]string{}
	goldenGot  = map[string]string{}
)

// check compares one case's line against the golden file, or records it under
// -update. Every line of the file is asserted: a line nothing produced is
// caught by TestMain after the run, and a case the file does not know about
// fails here. Neither can pass silently, which is the whole point of keeping
// the file — a gate that only prints is green on a regression.
func check(t *testing.T, name string, line string) {
	t.Helper()
	if strings.ContainsAny(name, " \t") {
		t.Fatalf("case name %q contains whitespace; the name is this line's key in %s", name, goldenPath)
	}
	goldenMu.Lock()
	_, dup := goldenGot[name]
	goldenGot[name] = line
	want, known := goldenWant[name]
	goldenMu.Unlock()

	if dup {
		t.Fatalf("case name %q is used twice; names are the keys of %s", name, goldenPath)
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
	// -run filter means they would see a partial set, and under -update that
	// would delete the cases the filter skipped.
	whole := true
	if f := flag.Lookup("test.run"); f != nil && f.Value.String() != "" {
		whole = false
	}
	if *update && !whole {
		fmt.Fprintln(os.Stderr, "-update records every case, so it cannot be combined with -run")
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
		b.WriteString(goldenGot[name])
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
