#!/bin/sh
# Copyright 2026 UMH Systems GmbH
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The gate on faulteip's exported surface. Every test of the eip input above
# this package asserts through it, so its exported API grows only on purpose:
# BUDGET is the number of exported declarations the package may carry, and a
# pull request that grows the surface bumps BUDGET in the same commit and says
# why. The gate also fails when the scanner finds nothing at all, because an
# empty package and a broken scanner print the same zero, and fails on any
# exported struct field: witness facts are methods, never fields.

set -eu

dir=$(cd "$(dirname "$0")" && pwd)
cd "$dir"

# BUDGET is the exported surface of this package: exported functions and
# methods on exported types, types, and top-level variables and constants,
# in every file Go builds into the package, which is every file but the
# *_test.go ones.
BUDGET=42

echo "check.sh: gofmt"
unformatted=$(gofmt -l .)
if [ -n "$unformatted" ]; then
	echo "check.sh: these files are not gofmt-clean:" >&2
	echo "$unformatted" >&2
	exit 1
fi

echo "check.sh: go vet"
go vet .

echo "check.sh: go build"
go build .

srcs=$(find . -maxdepth 1 -name '*.go' ! -name '*_test.go')

echo "check.sh: exported declarations against budget $BUDGET"
count=$(grep -hE '^(func [A-Z]|func \([a-zA-Z0-9_]+ \*?[A-Z][a-zA-Z0-9_]*\) [A-Z]|type [A-Z]|var [A-Z]|const [A-Z])' $srcs | wc -l)
if [ "$count" -eq 0 ]; then
	echo "check.sh: the scanner counted 0 exported declarations; an empty package and a broken scanner print the same zero" >&2
	exit 1
fi
if [ "$count" -gt "$BUDGET" ]; then
	echo "check.sh: $count exported declarations exceed the budget of $BUDGET; bump BUDGET in the same pull request and say why" >&2
	exit 1
fi
echo "check.sh: $count of $BUDGET exported declarations"

echo "check.sh: no exported struct fields"
fields=$(awk '
	/^type [A-Z][A-Za-z0-9_]* struct \{/ { instr = 1; next }
	instr && /^}/ { instr = 0 }
	instr && /^[ \t]+[A-Z][A-Za-z0-9_]*[ \t]/ { n++ }
	END { print n + 0 }
' $srcs)
if [ "$fields" -ne 0 ]; then
	echo "check.sh: $fields exported struct fields; witness facts are methods, never fields" >&2
	exit 1
fi

echo "check.sh: ok"
