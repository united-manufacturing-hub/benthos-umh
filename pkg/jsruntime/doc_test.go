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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestDocComments asserts the Go convention `go vet` does not enforce: every
// exported identifier — declarations and methods both — carries a doc
// comment whose first word, after an optional leading article ("A", "An",
// "The", the one form golint tolerates), is the identifier's own name.
//
// It would catch: an exported name added without a doc comment, a comment
// cut-and-pasted from another identifier (it stutters into the wrong name and
// fails), and a rename that updates the code but not the comment. A reader
// who greps for `Name …` to find out what a name means must not be handed
// prose that describes something else.
func TestDocComments(t *testing.T) {
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	var missing []string // file:line: identifier, for each offender
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || filepath.Ext(name) != ".go" || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					checkDoc(fset, d.Name, d.Doc, &missing)
					continue
				}
				// Exported methods only; methods on unexported types are
				// internal plumbing.
				if d.Name.IsExported() && recvTypeName(d.Recv) != "" {
					checkDoc(fset, d.Name, d.Doc, &missing)
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					switch s := s.(type) {
					case *ast.TypeSpec:
						checkDoc(fset, s.Name, firstNonNil(s.Doc, d.Doc), &missing)
					case *ast.ValueSpec:
						for _, n := range s.Names {
							checkDoc(fset, n, firstNonNil(s.Doc, d.Doc), &missing)
						}
					}
				}
			}
		}
	}
	if len(missing) > 0 {
		t.Errorf("exported identifiers without a doc comment starting with their own name:\n%s",
			strings.Join(missing, "\n"))
	}
}

// checkDoc records id at file:line when it is exported and its doc comment is
// missing or does not start with its own name (after an optional article).
func checkDoc(fset *token.FileSet, id *ast.Ident, doc *ast.CommentGroup, missing *[]string) {
	if !id.IsExported() {
		return
	}
	pos := fset.Position(id.Pos())
	if doc == nil {
		*missing = append(*missing, pos.String()+": "+id.Name+" has no doc comment")
		return
	}
	first := strings.TrimSpace(strings.Split(doc.Text(), "\n")[0])
	first = strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(first, "A "), "An "), "The ")
	if word, _, _ := strings.Cut(first, " "); word != id.Name {
		*missing = append(*missing, pos.String()+": "+id.Name+" documented as "+quote(first))
	}
}

func firstNonNil(a *ast.CommentGroup, b *ast.CommentGroup) *ast.CommentGroup {
	if a != nil {
		return a
	}
	return b
}

func quote(s string) string {
	return "\"" + s + "\""
}
