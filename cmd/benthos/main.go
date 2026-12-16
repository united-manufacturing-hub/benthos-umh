// Copyright 2023 UMH Systems GmbH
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

package main

import (
	"context"

	"github.com/redpanda-data/benthos/v4/public/service"

	_ "github.com/united-manufacturing-hub/benthos-umh/cmd/benthos/bundle"
)

// connectPatchedCommit is the commit of the patched Redpanda Connect copy
// (.connect-patched) this binary is built against. make build sets it with -X;
// scripts/verify-patched.sh reads it back from the binary's build settings and
// compares it with the copy. Nothing at runtime reads it.
var connectPatchedCommit string //nolint:unused // set by make build with -X

func main() {
	service.RunCLI(context.Background())
}
