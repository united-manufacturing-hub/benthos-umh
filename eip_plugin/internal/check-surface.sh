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

# Usage: check-surface.sh <package dir> <budget>
#
# Gates the exported surface of an eip_plugin/internal package. The eip
# input's tests reach these packages only through their exported API, so it
# changes only on purpose: <budget> is the exact number of exported
# declarations surface.go counts. The Makefile's test-eip target passes each
# package's budget; a pull request that changes a surface updates it there
# and says why. Exported struct fields are not allowed; state is read through
# methods.

set -eu

if [ "$#" -ne 2 ]; then
	echo "usage: check-surface.sh <package dir> <budget>" >&2
	exit 2
fi
case "$2" in
'' | *[!0-9]*)
	echo "check-surface.sh: budget \"$2\" is not a number" >&2
	exit 2
	;;
esac
budget=$2

scanner="$(cd "$(dirname "$0")" && pwd)/surface.go"
cd "$1"
pkg=$(basename "$(pwd)")

surface=$(go run "$scanner") || {
	echo "check-surface.sh: $pkg: surface.go failed to scan the package" >&2
	exit 1
}
decls=$(printf '%s\n' "$surface" | sed -n 1p)
structs=$(printf '%s\n' "$surface" | sed -n 2p)
fields=$(printf '%s\n' "$surface" | sed -n 3p)
case "$decls$structs$fields" in
'' | *[!0-9]*)
	echo "check-surface.sh: $pkg: unexpected surface.go output: $decls $structs $fields" >&2
	exit 1
	;;
esac
if [ "$decls" -ne "$budget" ]; then
	echo "check-surface.sh: $pkg: $decls exported declarations, the budget is $budget; if the change is deliberate, set the budget to $decls in the Makefile's test-eip target and say why in the pull request" >&2
	exit 1
fi
if [ "$structs" -eq 0 ]; then
	echo "check-surface.sh: $pkg: surface.go found no exported struct types" >&2
	exit 1
fi
if [ "$fields" -ne 0 ]; then
	echo "check-surface.sh: $pkg: exported struct fields are not allowed; use methods:" >&2
	printf '%s\n' "$surface" | sed -n '4,$p' >&2
	exit 1
fi
echo "check-surface.sh: $pkg: $decls exported declarations, matching the budget"
