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

# Tests for patch-connect.sh in a throwaway checkout with a fake Connect source
# (CONNECT_SRC), so no module is downloaded. Needs git and go. Runnable locally:
#   scripts/patch-connect.test.sh

set -euo pipefail

SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/patch-connect.sh"
ROOT="$(mktemp -d)"
trap 'rm -rf "$ROOT"' EXIT
FAILED=0

# The copy is committed without a git identity: the test has none either.
unset GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL EMAIL
export HOME="$ROOT/home" GIT_CONFIG_NOSYSTEM=1 GOFLAGS= GOTOOLCHAIN=local
mkdir -p "$HOME"

# A patch for x.txt from line $1 to line $2.
patch_file() {
  printf 'diff --git a/x.txt b/x.txt\n--- a/x.txt\n+++ b/x.txt\n@@ -1 +1 @@\n-%s\n+%s\n' "$1" "$2"
}

# A checkout with go.mod, go.sum, two patches that only apply in name order,
# and a Connect source with a file its own .gitignore matches.
new_checkout() {
  cd "$(mktemp -d "$ROOT/checkout.XXXXXX")"
  printf 'module example.com/m\n\ngo 1.22\n' > go.mod
  : > go.sum
  mkdir patches src
  patch_file one two > patches/a.patch
  patch_file two three > patches/b.patch
  echo one > src/x.txt
  echo ignored.txt > src/.gitignore
  echo kept > src/ignored.txt
  export CONNECT_SRC="$PWD/src"
}

# Runs the script; prints its exit code and whether it rebuilt the copy.
run() {
  local rc=0 out
  out="$("$SCRIPT" 2>&1)" || rc=$?
  case "$out" in
    *"is current"*) echo "$rc reused" ;;
    *"patched "*) echo "$rc rebuilt" ;;
    *) echo "$rc failed" ;;
  esac
}

check() {
  if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: want '$2', got '$3'"; FAILED=1; fi
}

new_checkout
check "a first run builds the copy" "0 rebuilt" "$(run)"
check "the patches apply in name order" "three" "$(cat .connect-patched/x.txt)"
check "the side modfile replaces Connect with the copy" \
  "./.connect-patched" "$(go mod edit -json go.patched.mod | sed -n 's/.*"Path": "\(\.\/[^"]*\)".*/\1/p')"
check "the committed go.mod is unchanged" "" "$(grep replace go.mod || true)"
check "the side sum file is a copy of go.sum" "" "$(cmp go.sum go.patched.sum)"
check "a second run reuses the copy" "0 reused" "$(run)"

echo tampered > .connect-patched/x.txt
check "an edited file rebuilds the copy" "0 rebuilt" "$(run)"
check "the rebuild restores the patched file" "three" "$(cat .connect-patched/x.txt)"
check "the rebuilt copy is reused" "0 reused" "$(run)"

echo extra > .connect-patched/new.go
check "an untracked file rebuilds the copy" "0 rebuilt" "$(run)"

echo changed > .connect-patched/ignored.txt
check "an edited file that .gitignore matches rebuilds the copy" "0 rebuilt" "$(run)"

rm .connect-patched/ignored.txt
check "a deleted file rebuilds the copy" "0 rebuilt" "$(run)"

patch_file three four > patches/c.patch
check "a new patch rebuilds the copy" "0 rebuilt" "$(run)"
check "the new patch is applied" "four" "$(cat .connect-patched/x.txt)"

mv patches/c.patch patches/d.patch
check "a renamed patch rebuilds the copy" "0 rebuilt" "$(run)"

echo '// comment' >> go.mod
check "a changed go.mod rebuilds the copy" "0 rebuilt" "$(run)"

rm go.patched.mod
check "a missing side modfile rebuilds the copy" "0 rebuilt" "$(run)"

new_checkout
"$SCRIPT" > /dev/null
patch_file one five > patches/z.patch
check "a patch that does not apply fails" "1 failed" "$(run)"

new_checkout
rm patches/*.patch
check "no patches fails" "1 failed" "$(run)"

exit "$FAILED"
