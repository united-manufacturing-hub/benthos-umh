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
# *_test.go ones and surface.go itself, whose ignore tag keeps it out. The
# unconnected-read rung raised it from 42 to 47 for the Tag type, PutTag,
# RefuseTagRead, and the Conn.UnconnectedReads and Conn.ConnectedRequests
# counters. The messagingMode rung raised it to 48 for Server.PartialTagRead,
# the fault that answers a Read Tag with status 0x06 and the bytes that fit,
# which no other arm can inject.
BUDGET=48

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

echo "check.sh: exported declarations against budget $BUDGET"
# surface.go is the scanner: it counts what go/types sees, which a regex over
# the source cannot. It prints the declaration count, the number of struct
# types it walked, the number of exported fields it found, and every field,
# one per line. Its nonzero exit and its unparseable output both fail the
# gate, so a broken scanner cannot pass as an honest one.
if ! surface=$(go run surface.go); then
	echo "check.sh: surface.go could not scan the package; a broken scanner fails the gate instead of printing a zero an honest one could print too" >&2
	exit 1
fi
decls=$(printf '%s\n' "$surface" | sed -n 1p)
structs=$(printf '%s\n' "$surface" | sed -n 2p)
fields=$(printf '%s\n' "$surface" | sed -n 3p)
case "$decls$structs$fields" in
'' | *[!0-9]*)
	echo "check.sh: surface.go printed \"$decls $structs $fields\" where its first three lines are the counts; a broken scanner fails the gate instead of printing a zero an honest one could print too" >&2
	exit 1
	;;
esac
if [ "$decls" -eq 0 ]; then
	echo "check.sh: the scanner counted 0 exported declarations; an empty package and a broken scanner print the same zero" >&2
	exit 1
fi
if [ "$decls" -gt "$BUDGET" ]; then
	echo "check.sh: $decls exported declarations exceed the budget of $BUDGET; bump BUDGET in the same pull request and say why" >&2
	exit 1
fi
echo "check.sh: $decls of $BUDGET exported declarations"

echo "check.sh: no exported struct fields"
if [ "$structs" -eq 0 ]; then
	echo "check.sh: the scanner walked 0 struct types; an empty field count cannot be told apart from a scanner that walked nothing" >&2
	exit 1
fi
if [ "$fields" -ne 0 ]; then
	echo "check.sh: $fields exported struct fields; witness facts are methods, never fields:" >&2
	printf '%s\n' "$surface" | sed -n '4,$p' >&2
	exit 1
fi

echo "check.sh: ok"
