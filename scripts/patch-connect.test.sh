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

ROOT="$(mktemp -d)"
trap 'rm -rf "$ROOT"' EXIT
FAILED=0
# A copy of the script, so a test can edit it.
SCRIPT="$ROOT/patch-connect.sh"
cp "$(dirname "${BASH_SOURCE[0]}")/patch-connect.sh" "$SCRIPT"

# The copy is committed without a git identity: the test has none either.
unset GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL EMAIL
export HOME="$ROOT/home" GIT_CONFIG_NOSYSTEM=1 GOFLAGS= GOTOOLCHAIN=local
mkdir -p "$HOME"

# A patch for x.txt from line $1 to line $2.
patch_file() {
  printf 'diff --git a/x.txt b/x.txt\n--- a/x.txt\n+++ b/x.txt\n@@ -1 +1 @@\n-%s\n+%s\n' "$1" "$2"
}

# A checkout with go.mod, go.sum, two patches that only apply in name order,
# and a Connect source with a file its own .gitignore matches. The checkout is
# a git repository with one commit, so a test can see whether the script
# touched it.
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
  printf '%s\n' '.connect-patched*' 'go.patched.*' > .gitignore
  export CONNECT_SRC="$PWD/src"
  git init -q
  git add -A
  git -c user.name=t -c user.email=t@localhost -c commit.gpgsign=false commit -qm checkout
}

# The checkout's commits, index and tree, which the script must never change.
parent_state() {
  git rev-list --count HEAD
  git status --porcelain
}

# The copy's own commit subject; empty when the copy has none.
copy_subject() {
  git -C .connect-patched --git-dir=.git --work-tree=. log -1 --format=%s 2>/dev/null || true
}

# Runs the script; prints its exit code and whether it rebuilt the copy.
run() {
  local rc=0 out
  out="$("$SCRIPT" 2>&1)" || rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "$rc failed"
  elif grep -q 'is current$' <<< "$out"; then
    echo "$rc reused"
  elif grep -q '^patched ' <<< "$out"; then
    echo "$rc rebuilt"
  else
    echo "$rc unknown"
  fi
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

rm go.patched.sum
check "a missing side sum file rebuilds the copy" "0 rebuilt" "$(run)"

echo 'example.com/x v1.0.0 h1:x=' > go.sum
check "a changed go.sum rebuilds the copy" "0 rebuilt" "$(run)"
check "the rebuild copies the new go.sum" "" "$(cmp go.sum go.patched.sum)"

echo '# changed' >> "$SCRIPT"
check "a changed script rebuilds the copy" "0 rebuilt" "$(run)"

# A run interrupted after it wrote go.mod but before the replace.
cp go.mod go.patched.mod
check "a side modfile without the replace rebuilds the copy" "0 rebuilt" "$(run)"
check "the rebuild writes the replace" "1" "$(grep -c 'connect-patched' go.patched.mod)"

rm -rf .connect-patched/.git
check "a copy without its .git rebuilds the copy" "0 rebuilt" "$(run)"
check "the rebuilt copy is reused after a missing .git" "0 reused" "$(run)"

rm -rf .connect-patched
check "a missing copy rebuilds it" "0 rebuilt" "$(run)"
check "no run leaves temporary files or the lock behind" "" \
  "$(ls -d .connect-patched.* go.patched.*.tmp.* 2>/dev/null || true)"

new_checkout
"$SCRIPT" > /dev/null
patch_file one five > patches/z.patch
before="$(parent_state)"
check "a patch that does not apply fails" "1 failed" "$(run)"
check "the failed copy holds the patches before it" "three" "$(cat .connect-patched/x.txt)"
check "the failed copy has no commit" "" "$(copy_subject)"
check "a failed run fails again rather than reusing the copy" "1 failed" "$(run)"
patch_file three five > patches/z.patch
check "the fixed patch rebuilds the copy" "0 rebuilt" "$(run)"
check "the fixed patch is applied" "five" "$(cat .connect-patched/x.txt)"
check "the copy after the fix is reused" "0 reused" "$(run)"
check "no run changed the checkout's own repository" "$before" "$(parent_state)"

# Concurrent runs from a stale copy: before the lock, one run could delete the
# copy between the other's git init and git commit, which then committed to
# the checkout's repository.
new_checkout
for round in 1 2 3; do
  echo "// round $round" >> go.mod
  git add go.mod
  git -c user.name=t -c user.email=t@localhost -c commit.gpgsign=false commit -qm "round $round"
  before="$(parent_state)"
  pids=()
  for i in 1 2 3; do
    "$SCRIPT" > "out.$round.$i" 2>&1 &
    pids+=("$!")
  done
  rcs=""
  for pid in "${pids[@]}"; do
    rc=0
    wait "$pid" || rc=$?
    rcs="$rcs$rc"
  done
  check "concurrent runs (round $round) all succeed" "000" "$rcs"
  check "concurrent runs (round $round) rebuild the copy once" "1" "$(cat out.$round.* | grep -c '^patched ')"
  check "concurrent runs (round $round) leave a valid copy" "0 reused" "$(run)"
  check "concurrent runs (round $round) leave the patched file" "three" "$(cat .connect-patched/x.txt)"
  rm out.$round.*
  check "concurrent runs (round $round) never touch the checkout's repository" "$before" "$(parent_state)"
done

# A lock whose process has exited is removed; a live one is waited for.
new_checkout
mkdir .connect-patched.lock
sh -c 'echo "$$" > .connect-patched.lock/pid'
check "a lock whose process has exited is taken over" "0 rebuilt" "$(run)"
sleep 30 &
holder=$!
mkdir .connect-patched.lock
echo "$holder" > .connect-patched.lock/pid
check "a held lock times out" "1 failed" "$(PATCH_CONNECT_LOCK_TIMEOUT=1 run)"
check "a timed-out run keeps the other run's lock" "$holder" "$(cat .connect-patched.lock/pid)"
kill "$holder"
wait "$holder" 2>/dev/null || true
rm -rf .connect-patched.lock

# A git repository the script must not fall through to when the copy has no
# .git: GIT_DIR in the environment points at the checkout's.
new_checkout
before="$(parent_state)"
check "a run with GIT_DIR set builds the copy" "0 rebuilt" "$(GIT_DIR="$PWD/.git" run)"
check "a run with GIT_DIR set does not touch the checkout's repository" "$before" "$(parent_state)"

new_checkout
rm patches/*.patch
check "no patches fails" "1 failed" "$(run)"

exit "$FAILED"
