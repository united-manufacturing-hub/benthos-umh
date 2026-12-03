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

// surface.go measures the exported surface check.sh gates, from go/types'
// view of the package, because a regex over the source cannot see what Go
// sees: a declaration grouped inside a var (, const ( or type ( block, and
// a struct field with no whitespace after its name, match nothing. check.sh
// runs it with go run; the ignore tag keeps it out of the package's build
// and go vet. It prints the number of exported declarations, the number of
// exported struct types it scanned for fields, the number of exported struct
// fields it found, and every exported struct field it found, one per line,
// and exits nonzero when the package does not load or type-check, so a
// broken scanner fails the gate instead of printing a zero an honest one
// could print too.

package main

import (
	"fmt"
	"go/token"
	"go/types"
	"os"

	"golang.org/x/tools/go/packages"
)

func main() {
	pkgs, err := packages.Load(&packages.Config{
		Mode: packages.NeedName | packages.NeedTypes | packages.NeedTypesInfo | packages.NeedSyntax,
	}, ".")
	if err != nil {
		fmt.Fprintf(os.Stderr, "surface: could not load the package: %v\n", err)
		os.Exit(1)
	}
	if len(pkgs) != 1 {
		fmt.Fprintf(os.Stderr, "surface: loaded %d packages, want 1\n", len(pkgs))
		os.Exit(1)
	}
	if len(pkgs[0].Errors) > 0 {
		for _, e := range pkgs[0].Errors {
			fmt.Fprintf(os.Stderr, "surface: %v\n", e)
		}
		os.Exit(1)
	}

	// The declarations are the ones go doc -all lists: exported functions,
	// methods on exported types, types, and top-level variables and
	// constants. The methods of an interface are part of its counted
	// declaration; the methods of every other type are counted one by one.
	scope := pkgs[0].Types.Scope()
	decls, structs := 0, 0
	var fields []string
	for _, name := range scope.Names() {
		if !token.IsExported(name) {
			continue
		}
		switch obj := scope.Lookup(name).(type) {
		case *types.Func, *types.Var, *types.Const:
			decls++
		case *types.TypeName:
			decls++
			named, ok := obj.Type().(*types.Named)
			if !ok {
				continue // an alias carries no methods of its own
			}
			under := named.Underlying()
			if _, iface := under.(*types.Interface); iface {
				continue
			}
			for i := range named.NumMethods() {
				if token.IsExported(named.Method(i).Name()) {
					decls++
				}
			}
			if _, structType := under.(*types.Struct); !structType {
				continue
			}
			structs++
			st := under.(*types.Struct)
			for i := range st.NumFields() {
				if token.IsExported(st.Field(i).Name()) {
					fields = append(fields, name+"."+st.Field(i).Name())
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
