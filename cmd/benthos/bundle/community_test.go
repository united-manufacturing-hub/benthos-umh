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

package bundle_test

import (
	"go/build"
	"os/exec"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Redpanda Connect components", func() {
	const (
		connect   = "github.com/redpanda-data/connect/"
		community = connect + "v4/public/components/community"
		text      = connect + "v4/public/components/text"
	)

	It("imports every component of the community bundle except text", func() {
		bundle, err := build.ImportDir(".", 0)
		Expect(err).NotTo(HaveOccurred())
		upstream, err := build.Import(community, ".", 0)
		Expect(err).NotTo(HaveOccurred())

		ours := slices.DeleteFunc(bundle.Imports, func(p string) bool { return !strings.HasPrefix(p, connect) })
		want := slices.DeleteFunc(upstream.Imports, func(p string) bool { return p == text })
		Expect(ours).To(ConsistOf(want),
			"sync the Redpanda Connect imports in package.go with %s", community)
	})

	It("does not link github.com/dlclark/regexp2 v1", func() {
		out, err := exec.Command("go", "list", "-deps", ".").Output()
		Expect(err).NotTo(HaveOccurred())
		Expect(strings.Fields(string(out))).NotTo(ContainElement("github.com/dlclark/regexp2"))
	})
})
