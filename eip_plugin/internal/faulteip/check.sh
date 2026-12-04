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

# Gates faulteip's exported surface. The eip input's tests assert through it,
# so it changes only on purpose: BUDGET is the exact number of exported
# declarations surface.go counts, and a pull request that changes the surface
# updates BUDGET and says why. Exported struct fields are not allowed; witness
# facts are methods.

set -eu

cd "$(dirname "$0")"

BUDGET=45

surface=$(go run surface.go) || {
	echo "check.sh: surface.go failed to scan the package" >&2
	exit 1
}
decls=$(printf '%s\n' "$surface" | sed -n 1p)
structs=$(printf '%s\n' "$surface" | sed -n 2p)
fields=$(printf '%s\n' "$surface" | sed -n 3p)
case "$decls$structs$fields" in
'' | *[!0-9]*)
	echo "check.sh: unexpected surface.go output: $decls $structs $fields" >&2
	exit 1
	;;
esac
if [ "$decls" -ne "$BUDGET" ]; then
	echo "check.sh: $decls exported declarations, BUDGET is $BUDGET; if the change is deliberate, set BUDGET=$decls and say why in the pull request" >&2
	exit 1
fi
if [ "$structs" -eq 0 ]; then
	echo "check.sh: surface.go found no exported struct types" >&2
	exit 1
fi
if [ "$fields" -ne 0 ]; then
	echo "check.sh: exported struct fields are not allowed; use methods:" >&2
	printf '%s\n' "$surface" | sed -n '4,$p' >&2
	exit 1
fi
echo "check.sh: $decls exported declarations, matching BUDGET"
