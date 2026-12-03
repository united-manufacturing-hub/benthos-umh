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

package jsruntime_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/jsruntime"
)

// panickingCache is a cache whose Set panics, standing in for any Go code
// bound into the runtime that can panic. It is the one such dependency a test
// can inject through WithCache.
type panickingCache struct{}

func (panickingCache) Set(context.Context, string, any) error  { panic("native binding panicked") }
func (panickingCache) Get(context.Context, string) (any, bool) { return nil, false }
func (panickingCache) Delete(context.Context, string) error    { return nil }
func (panickingCache) Close() error                            { return nil }

// The half of the panic guard boundary_test.go does not reach.
//
// TestNativePanicIsAnError already pins that a panic inside a binding comes
// back as an error wrapping ErrNativePanic rather than reaching the process.
// It drives that through Run only, and it does not look at what happens to
// the runtime afterwards. Both gaps matter: tag_processor's condition `if`
// runs through RunBool, not Run, and the discard is the difference between
// one bad message and a poisoned runtime handed to the next one.
//
// Two properties, one visible to a script and one to an operator:
//
//  1. A native panic becomes an error that identifies itself as
//     ErrNativePanic and carries what panicked — from both Run and RunBool,
//     because tag_processor's condition `if` runs through RunBool.
//  2. The runtime that saw the panic is discarded, not pooled: a global the
//     panicking script set before the panic must NOT reach a later run,
//     because sync.Pool is LIFO and a pooled runtime would hand that global
//     straight to the next run on the same P.
func TestRunTurnsANativePanicIntoAnErrorAndDiscardsTheRuntime(t *testing.T) {
	res := service.MockResources()
	newRunner := func() *jsruntime.Runner {
		return jsruntime.New(
			jsruntime.WithNodeRED(res.Logger()),
			jsruntime.WithCache(panickingCache{}),
			jsruntime.WithProtobuf(),
		)
	}
	ctx := context.Background()

	// The script sets a global BEFORE the panicking call, so the discard —
	// not the run — is what keeps the global from the next run.
	source := `globalThis.survivor = "set-before-the-panic"; cache.set("k", 1); return msg;`
	panicking, err := jsruntime.Compile("panicking.js", source)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	aftermath, err := jsruntime.Compile("aftermath.js", `return (typeof globalThis.survivor === "undefined") ? "fresh" : "poisoned";`)
	if err != nil {
		t.Fatalf("compile aftermath: %v", err)
	}

	t.Run("Run", func(t *testing.T) {
		r := newRunner()
		_, err := r.Run(ctx, panicking, nil)
		if err == nil {
			t.Fatal("a native panic produced no error")
		}
		if !errors.Is(err, jsruntime.ErrNativePanic) {
			t.Errorf("the error does not identify itself as a native panic: %v", err)
		}
		if !strings.Contains(err.Error(), "native binding panicked") {
			t.Errorf("the error does not carry what panicked: %v", err)
		}
		got, err := r.Run(ctx, aftermath, nil)
		if err != nil {
			t.Fatalf("the aftermath run failed: %v", err)
		}
		if got != "fresh" {
			t.Errorf("the panicked runtime was pooled, not discarded: a later run saw the global it left behind (%v)", got)
		}
	})

	t.Run("RunBool", func(t *testing.T) {
		r := newRunner()
		_, err := r.RunBool(ctx, panicking, nil)
		if err == nil {
			t.Fatal("a native panic produced no error from RunBool")
		}
		if !errors.Is(err, jsruntime.ErrNativePanic) {
			t.Errorf("the RunBool error does not identify itself as a native panic: %v", err)
		}
		got, err := r.Run(ctx, aftermath, nil)
		if err != nil {
			t.Fatalf("the aftermath run failed: %v", err)
		}
		if got != "fresh" {
			t.Errorf("the panicked runtime was pooled, not discarded: a later run saw the global it left behind (%v)", got)
		}
	})
}
