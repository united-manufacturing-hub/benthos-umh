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

package jsruntime

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// TestExportedSurface pins the package's exported surface to the exact
// thirty-three identifiers the spec freezes: twenty-five declarations and
// eight methods.
//
// It would catch: any new exported name (the thirty-fourth identifier), a
// name renamed or silently swapped for another (the set comparison fails
// even when the counts hold), and any method that appears or disappears
// without touching declarations (the two counts are asserted separately,
// so a declaration cannot hide as a method or vice versa).
//
// The counting rule, made explicit because the spec's own count was wrong
// twice under two different rules: a declaration is an exported top-level
// func, type, var, or const, with each named constant in a const block
// counting as one declaration (the eight DropReason values are eight
// declarations, not one const block). A method on an exported type is NOT
// a declaration — the methods are the eight, listed as Type.Method.
func TestExportedSurface(t *testing.T) {
	decls, methods, err := exportedSurface(".")
	if err != nil {
		t.Fatalf("parsing the package's own files: %v", err)
	}

	if got := len(decls); got != 25 {
		t.Errorf("declaration count = %d, want 25: %v", got, decls)
	}
	if got := len(methods); got != 8 {
		t.Errorf("method count = %d, want 8: %v", got, methods)
	}

	// The golden file carries a .golden suffix because the repo's .gitignore
	// excludes *.txt — an ignored golden is a surface test that passes only
	// on the machine that wrote it.
	goldenDecls, goldenMethods, err := readSurfaceGolden("testdata/exported.golden")
	if err != nil {
		t.Fatalf("reading the golden file: %v", err)
	}
	if !reflect.DeepEqual(decls, goldenDecls) {
		t.Errorf("declaration set drifted from the golden file:\n got  %v\n want %v",
			decls, goldenDecls)
	}
	if !reflect.DeepEqual(methods, goldenMethods) {
		t.Errorf("method set drifted from the golden file:\n got  %v\n want %v",
			methods, goldenMethods)
	}
}

// exportedSurface returns the package's exported declarations and methods,
// both sorted, by parsing every non-test .go file in dir. Declarations are
// plain names; methods are "Type.Method" so two types with a same-named
// method still count as two.
func exportedSurface(dir string) ([]string, []string, error) {
	var decls, methods []string
	fset := token.NewFileSet()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || filepath.Ext(name) != ".go" || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			return nil, nil, err
		}
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					if d.Name.IsExported() {
						decls = append(decls, d.Name.Name)
					}
					continue
				}
				// A method counts only when the method name and the
				// receiver's base type are both exported.
				if d.Name.IsExported() && recvTypeName(d.Recv) != "" {
					methods = append(methods, recvTypeName(d.Recv)+"."+d.Name.Name)
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					switch s := s.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() {
							decls = append(decls, s.Name.Name)
						}
					case *ast.ValueSpec: // consts and vars, one entry per name
						for _, n := range s.Names {
							if n.IsExported() {
								decls = append(decls, n.Name)
							}
						}
					}
				}
			}
		}
	}
	slices.Sort(decls)
	slices.Sort(methods)
	return decls, methods, nil
}

// recvTypeName returns the receiver's base type name when that type is
// exported, else "" (methods on unexported types, like option, are the
// package's own plumbing and not part of the surface).
func recvTypeName(recv *ast.FieldList) string {
	if len(recv.List) != 1 {
		return ""
	}
	expr := recv.List[0].Type
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	if id, ok := expr.(*ast.Ident); ok && id.IsExported() {
		return id.Name
	}
	return ""
}

// readSurfaceGolden parses the golden file's two sorted sections.
func readSurfaceGolden(path string) ([]string, []string, error) {
	var decls, methods []string
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	section := ""
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue // blank line or comment
		}
		switch line {
		case "declarations:":
			section = "decls"
		case "methods:":
			section = "methods"
		default:
			switch section {
			case "decls":
				decls = append(decls, line)
			case "methods":
				methods = append(methods, line)
			default:
				return nil, nil, fmt.Errorf("golden file entry %q before any section header", line)
			}
		}
	}
	return decls, methods, nil
}
