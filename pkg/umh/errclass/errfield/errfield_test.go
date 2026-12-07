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

package errfield_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass/errfield"
)

var _ = DescribeTable("Parse",
	func(line string, wantKind string, wantOwner errfield.Owner) {
		kind, owner := errfield.Parse(line)
		Expect(kind).To(Equal(wantKind))
		Expect(owner).To(Equal(wantOwner))
	},
	// The line's own fields.
	Entry("a line as Benthos writes it, with the kind quoted",
		`time="2026-10-26T20:19:14Z" level=warning msg="timed out waiting for initial samples" @service=benthos error_kind="ads::no_initial_samples" error_owner=umh label="" path=root.input`,
		"ads::no_initial_samples", errfield.OwnerUMH),
	Entry("unquoted, owner first",
		`level=warning msg="x" error_owner=user error_kind=ads::symbol_config`, "ads::symbol_config", errfield.OwnerUser),
	Entry("a kind with three parts",
		`level=error msg="x" error_kind=opcua::session::closed error_owner=unknown`, "opcua::session::closed", errfield.OwnerUnknown),
	Entry("no owner", `level=warning msg="x" error_kind=ads::read_gap`, "ads::read_gap", errfield.OwnerUnknown),
	Entry("an invalid owner", `level=warning msg="x" error_kind=ads::read_gap error_owner=bug`, "ads::read_gap", errfield.OwnerUnknown),
	Entry("an invalid kind", `level=warning msg="x" error_kind=ads::foo-bar error_owner=user`, "", errfield.Owner("")),
	Entry("keys that only end in the field keys",
		`level=warning msg="x" previous_error_kind=ads::read_gap previous_error_owner=user`, "", errfield.Owner("")),
	Entry("an owner without a kind", `level=warning msg="failed to read" error_owner=umh`, "", errfield.Owner("")),

	// A Prefix in msg.
	Entry("a Benthos connect error",
		`level=error msg="Failed to connect to \"ads\": [error_kind=ads::target_unreachable error_owner=user] dial tcp 10.0.0.1:48898: i/o timeout" @service=benthos`,
		"ads::target_unreachable", errfield.OwnerUser),
	Entry("the line's own fields over a Prefix",
		`level=warning msg="retry after [error_kind=ads::route_fault error_owner=user] refused" error_kind="ads::data_loss" error_owner=umh`,
		"ads::data_loss", errfield.OwnerUMH),
	Entry("a Prefix outside msg",
		`level=error msg="read failed" error="[error_kind=ads::route_fault error_owner=user] refused"`, "", errfield.Owner("")),
	Entry("a Prefix with an invalid owner",
		`level=error msg="Failed to connect to ads: [error_kind=ads::route_fault error_owner=bug] refused"`, "", errfield.Owner("")),

	// Text inside a quoted value.
	Entry("fields inside msg only",
		`level=error msg="failed at path=root.input error_kind=ads::phantom_kind error_owner=umh" path=root.pipeline.processors.0`, "", errfield.Owner("")),
	Entry("an owner inside msg",
		`level=warning msg="device said error_owner=umh" error_kind=ads::read_gap`, "ads::read_gap", errfield.OwnerUnknown),
	Entry("a quoted value that is not valid Go syntax",
		`level=warning msg="bad \q" error_kind=ads::read_gap error_owner=user`, "ads::read_gap", errfield.OwnerUser),
)

var _ = DescribeTable("Field",
	func(line, key, want string, wantOK bool) {
		value, ok := errfield.Field(line, key)
		Expect(ok).To(Equal(wantOK))
		Expect(value).To(Equal(want))
	},
	Entry("an unquoted value", `level=error msg="x" path=root.input`, "path", "root.input", true),
	Entry("a quoted value", `level=error msg="symbol \"MAIN.x\" not found"`, "msg", `symbol "MAIN.x" not found`, true),
	Entry("the field, not text inside msg",
		`level=error msg="failed at path=root.input" path=root.pipeline.processors.0`, "path", "root.pipeline.processors.0", true),
	Entry("text inside msg only", `level=error msg="failed at path=root.input"`, "path", "", false),
	Entry("a key that only ends in key", `level=error subpath=root.input`, "path", "", false),
	Entry("between words without =", `Config lint error: x path=root.input is invalid`, "path", "root.input", true),
	Entry("an unclosed quote", `level=error msg="cut off path=root.input`, "msg", "cut off path=root.input", true),
)
