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
	"context"
	"fmt"

	"github.com/dop251/goja"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/cache"
)

// WithCache binds cache.set/get/exists/delete to c. Cache operations are made
// with the context passed to Run. The interface has no Exists: the
// JavaScript exists() is synthesized from Get's second return, as the plugin
// does today.
//
// Errors from cache operations are logged at Error level onto the logger the
// Node-RED grant carried, when there is one; a runner granted cache but no
// console has nowhere to log them, and they are swallowed. Both plugins grant
// both.
func WithCache(c cache.Cache) Option {
	return option(func(r *Runner) {
		r.granted = append(r.granted, "cache")
		r.cache = c
	})
}

// bindCache binds the four cache.* methods onto vm, byte-identical to the
// binding nodered_js shipped before this package existed. In particular a
// cache.get miss returns undefined, not null.
func bindCache(ctx context.Context, vm *goja.Runtime, c cache.Cache, l Logger) error {
	cacheObj := map[string]any{
		"set": func(key string, value any) {
			err := c.Set(ctx, key, value)
			if err != nil && l != nil {
				l.Error(fmt.Sprintf("cache.set failed: %v", err))
			}
		},
		"get": func(key string) any {
			v, ok := c.Get(ctx, key)
			if !ok {
				if l != nil {
					l.Error(fmt.Sprintf("cache.get: key %q not found. Use cache.exists(key) to check before reading.", key))
				}
				return goja.Undefined()
			}
			return v
		},
		"exists": func(key string) bool {
			_, exists := c.Get(ctx, key)
			return exists
		},
		"delete": func(key string) {
			err := c.Delete(ctx, key)
			if err != nil && l != nil {
				l.Error(fmt.Sprintf("cache.delete failed: %v", err))
			}
		},
	}
	return vm.Set("cache", cacheObj)
}
