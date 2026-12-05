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

//go:build ignore

// surface.go counts the exported surface that check-surface.sh gates. Run
// from a package directory, it parses the files Go builds into that package
// and prints three lines: the number of
// exported declarations, the number of exported struct types, and the number
// of exported struct fields, followed by each such field. It exits nonzero
// when the package does not parse.
//
// A declaration is an exported func, var, const or type, or an exported
// method on an exported type. The ignore tag keeps this file out of the
// package's build.

package main

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"os"
)

func main() {
	bp, err := build.ImportDir(".", 0)
	if err != nil {
		fail(err)
	}
	fset := token.NewFileSet()
	decls, structs := 0, 0
	var fields []string
	for _, name := range bp.GoFiles {
		f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			fail(err)
		}
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Name.IsExported() && (d.Recv == nil || ast.IsExported(recvType(d.Recv.List[0].Type))) {
					decls++
				}
			case *ast.GenDecl:
				for _, s := range d.Specs {
					switch s := s.(type) {
					case *ast.ValueSpec:
						for _, n := range s.Names {
							if n.IsExported() {
								decls++
							}
						}
					case *ast.TypeSpec:
						if !s.Name.IsExported() {
							continue
						}
						decls++
						st, ok := s.Type.(*ast.StructType)
						if !ok || s.Assign.IsValid() {
							continue
						}
						structs++
						for _, fl := range st.Fields.List {
							names := fl.Names
							if len(names) == 0 { // embedded: the field is named after its type
								names = []*ast.Ident{{Name: recvType(fl.Type)}}
							}
							for _, n := range names {
								if n.IsExported() {
									fields = append(fields, s.Name.Name+"."+n.Name)
								}
							}
						}
					}
				}
			}
		}
	}
	fmt.Println(decls)
	fmt.Println(structs)
	fmt.Println(len(fields))
	for _, f := range fields {
		fmt.Println(f)
	}
}

// recvType returns the base type name of a receiver or embedded field,
// stripping pointers, type parameters and package qualifiers.
func recvType(e ast.Expr) string {
	for {
		switch t := e.(type) {
		case *ast.StarExpr:
			e = t.X
		case *ast.IndexExpr:
			e = t.X
		case *ast.IndexListExpr:
			e = t.X
		case *ast.SelectorExpr:
			e = t.Sel
		case *ast.ParenExpr:
			e = t.X
		case *ast.Ident:
			return t.Name
		default:
			return ""
		}
	}
}

func fail(err error) {
	fmt.Fprintf(os.Stderr, "surface: %v\n", err)
	os.Exit(1)
}
