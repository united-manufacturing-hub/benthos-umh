#!/usr/bin/env bash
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

# Fails unless the Go binary $1 was built against the patched Redpanda Connect
# copy (see patch-connect.sh): its build settings must carry the
# connect_patched tag, and the Connect module must be replaced by the copy.
# An unpatched build compiles, so only this check catches one.
#
# Usage: verify-patched.sh <binary>

set -euo pipefail

CONNECT_PKG="${CONNECT_PKG:-github.com/redpanda-data/connect/v4}"
CONNECT_VENDOR="${CONNECT_VENDOR:-.connect-patched}"

bin="${1:?usage: verify-patched.sh <binary>}"
info="$(go version -m "$bin")"

fail() {
  echo "verify-patched: $bin $1" >&2
  exit 1
}

# go version -m prints tab-separated lines: "build -tags=a,b" and
# "dep <module> <version>", followed by "=> <path> <version>" for a replace.
printf '%s\n' "$info" | awk -F'\t' '
  $2 == "build" && $3 ~ /^-tags=/ {
    n = split(substr($3, 7), tags, ",")
    for (i = 1; i <= n; i++) if (tags[i] == "connect_patched") found = 1
  }
  END { exit !found }' ||
  fail "was not built with -tags=connect_patched"

printf '%s\n' "$info" | awk -F'\t' -v pkg="$CONNECT_PKG" -v dir="./$CONNECT_VENDOR" '
  dep { if ($2 == "=>" && $3 == dir) found = 1; dep = 0 }
  $2 == "dep" && $3 == pkg { dep = 1 }
  END { exit !found }' ||
  fail "does not replace $CONNECT_PKG with ./$CONNECT_VENDOR"

echo "$bin is built against patched $CONNECT_PKG"
