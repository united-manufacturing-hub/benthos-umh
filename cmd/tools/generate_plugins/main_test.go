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

package main

import (
	"os"
	"path/filepath"
	"regexp"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("umh_plugins_gen.go", func() {
	It("should list every plugin the *_plugin directories register", func() {
		// detectSource tags a plugin as benthos-umh only if this list has it, so
		// a plugin directory added without regenerating the list is exported as
		// upstream.
		repoRoot := filepath.Join("..", "..", "..")
		registered, err := findUMHPlugins(repoRoot)
		Expect(err).NotTo(HaveOccurred())

		generated, err := os.ReadFile(filepath.Join(repoRoot, "cmd", "schema-export", "umh_plugins_gen.go"))
		Expect(err).NotTo(HaveOccurred())
		var listed []string
		for _, match := range regexp.MustCompile(`"([^"]+)":\s*true,`).FindAllStringSubmatch(string(generated), -1) {
			listed = append(listed, match[1])
		}

		Expect(listed).To(Equal(registered), "run go run ./cmd/tools/generate_plugins . to regenerate the list")
	})
})
