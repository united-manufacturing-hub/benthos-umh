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

# A checkout with go.mod, a non-empty go.sum, two patches that only apply in
# name order, and a Connect source with a file its own .gitignore matches. The
# checkout is a git repository with one commit, so a test can see whether the
# script touched it.
new_checkout() {
  cd "$(mktemp -d "$ROOT/checkout.XXXXXX")"
  printf 'module example.com/m\n\ngo 1.22\n' > go.mod
  echo 'example.com/a v1.0.0 h1:a=' > go.sum
  mkdir patches src
  patch_file one two > patches/a.patch
  patch_file two three > patches/b.patch
  echo one > src/x.txt
  echo 'ignored*' > src/.gitignore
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

# The copy's HEAD commit; empty when the copy has none. A rebuild creates a
# new one even when its subject (the stamp) is the same, so this tells a
# repair that kept the copy from a rebuild that replaced it.
copy_commit() {
  git -C .connect-patched --git-dir=.git --work-tree=. rev-parse HEAD 2>/dev/null || true
}

# Prints "same" when files $1 and $2 have the same bytes; nothing otherwise,
# also when one of them is missing.
same() {
  if cmp -s "$1" "$2"; then echo same; fi
}

# Runs the script; prints its exit code and whether it rebuilt the copy. A
# run that reports the copy current and then rebuilds anyway counts as a
# rebuild: the reuse path must exit before the rebuild.
run() {
  local rc=0 out
  out="$("$SCRIPT" 2>&1)" || rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "$rc failed"
  elif grep -q '^patched ' <<< "$out"; then
    echo "$rc rebuilt"
  elif grep -q 'is current$' <<< "$out"; then
    echo "$rc reused"
  else
    echo "$rc unknown"
  fi
}

check() {
  if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: want '$2', got '$3'"; FAILED=1; fi
}

new_checkout
"$SCRIPT" > /dev/null
check "the patches apply in name order" "three" "$(cat .connect-patched/x.txt)"
check "the committed go.mod is unchanged" "" "$(grep replace go.mod || true)"
check "the side sum file is a copy of go.sum" "same" "$(same go.sum go.patched.sum)"
check "a second run reuses the copy, whose side modfile replaces Connect with it" \
  "0 reused ./.connect-patched" \
  "$(run) $(go mod edit -json go.patched.mod | sed -n 's/.*"Path": "\(\.\/[^"]*\)".*/\1/p')"

echo tampered > .connect-patched/x.txt
check "an edited file rebuilds the copy and the rebuild restores it" \
  "0 rebuilt three" "$(run) $(cat .connect-patched/x.txt)"

echo extra > .connect-patched/new.go
check "an untracked file rebuilds the copy" "0 rebuilt" "$(run)"

echo changed > .connect-patched/ignored.txt
check "an edited file that .gitignore matches rebuilds the copy" "0 rebuilt" "$(run)"

echo new > .connect-patched/ignored-new.txt
check "a new file that .gitignore matches rebuilds the copy" "0 rebuilt" "$(run)"

rm .connect-patched/ignored.txt
check "a deleted file rebuilds the copy" "0 rebuilt" "$(run)"

# A corrupt index leaves git log working while git status fails with no
# porcelain output, which must count as not clean, not as clean.
echo broken > .connect-patched/.git/index
check "a copy whose git status fails is rebuilt" "0 rebuilt" "$(run)"

# git apply skips the text before the diff, so the copy's files stay the same:
# only the patch's bytes change.
{ echo 'Reworded description'; cat patches/b.patch; } > patches/b.patch.new
mv patches/b.patch.new patches/b.patch
check "a patch edited in place rebuilds the copy" "0 rebuilt" "$(run)"

patch_file three four > patches/c.patch
check "a new patch rebuilds the copy and is applied" \
  "0 rebuilt four" "$(run) $(cat .connect-patched/x.txt)"

mv patches/c.patch patches/d.patch
check "a renamed patch rebuilds the copy" "0 rebuilt" "$(run)"

echo '// comment' >> go.mod
check "a changed go.mod rebuilds the copy" "0 rebuilt" "$(run)"

rm go.patched.mod
check "a missing side modfile is regenerated without a rebuild and is valid again" \
  "0 reused ./.connect-patched" \
  "$(run) $(go mod edit -json go.patched.mod | sed -n 's/.*"Path": "\(\.\/[^"]*\)".*/\1/p')"

rm go.patched.sum
check "a missing side sum file is regenerated without a rebuild and is a copy of go.sum again" \
  "0 reused same" "$(run) $(same go.sum go.patched.sum)"

# The side files are compared byte for byte, not searched for the replace:
# a malformed directive after the valid one must fail the comparison too.
# The copy is still current, so it is repaired in place, not rebuilt.
printf '\nreplace example.com/broken =>\n' >> go.patched.mod
before_commit="$(copy_commit)"
check "a side modfile that differs beyond the replace is repaired without a rebuild" \
  "0 reused ./.connect-patched $before_commit" \
  "$(run) $(go mod edit -json go.patched.mod | sed -n 's/.*"Path": "\(\.\/[^"]*\)".*/\1/p') $(copy_commit)"

echo 'example.com/extra v1.0.0 h1:e=' >> go.patched.sum
check "a side sum file that differs from go.sum is repaired without a rebuild" \
  "0 reused same $before_commit" "$(run) $(same go.sum go.patched.sum) $(copy_commit)"

echo 'example.com/x v1.0.0 h1:x=' > go.sum
check "a changed go.sum rebuilds the copy and the rebuild copies the new go.sum" \
  "0 rebuilt same" "$(run) $(same go.sum go.patched.sum)"

echo '# changed' >> "$SCRIPT"
check "a changed script rebuilds the copy" "0 rebuilt" "$(run)"

# A run interrupted after it copied go.mod but before the replace: the copy is
# still current, so only the side modfile is regenerated.
cp go.mod go.patched.mod
before_commit="$(copy_commit)"
check "a side modfile without the replace is regenerated without a rebuild and now replaces Connect with the copy" \
  "0 reused 1 $before_commit" \
  "$(run) $(grep -c 'connect-patched' go.patched.mod 2>/dev/null || true) $(copy_commit)"

rm -rf .connect-patched/.git
check "a copy without its .git rebuilds the copy" "0 rebuilt" "$(run)"

rm -rf .connect-patched
"$SCRIPT" > /dev/null
check "no run leaves temporary files or the lock behind" "" \
  "$(ls -d .connect-patched.* go.patched.*.tmp.* 2>/dev/null || true)"

new_checkout
"$SCRIPT" > /dev/null
patch_file one five > patches/z.patch
before="$(parent_state)"
check "a patch that does not apply fails, and a later run fails again rather than reusing the copy" \
  "1 failed 1 failed" "$(run) $(run)"
check "the failed copy holds the patches before it" "three" "$(cat .connect-patched/x.txt)"
check "the failed copy has no commit" "" "$(copy_subject)"
patch_file three five > patches/z.patch
check "the fixed patch rebuilds the copy and is applied" \
  "0 rebuilt five" "$(run) $(cat .connect-patched/x.txt)"
check "no run changed the checkout's own repository" "$before" "$(parent_state)"

# Concurrent runs from a stale copy take turns: one rebuilds it, and the
# others then find it current. This checks the outcome only. The test cannot
# force the interleaving in which two runs would overlap without the lock.
new_checkout
"$SCRIPT" > /dev/null
echo '// stale' >> go.mod
pids=()
for i in 1 2 3; do
  "$SCRIPT" > "out.$i" 2>&1 &
  pids+=("$!")
done
rcs=""
for pid in "${pids[@]}"; do
  rc=0
  wait "$pid" || rc=$?
  rcs="$rcs$rc"
done
check "concurrent runs all succeed" "000" "$rcs"
check "concurrent runs rebuild the copy once" "1" "$(cat out.* | grep -c '^patched ')"
check "concurrent runs leave the patched file" "three" "$(cat .connect-patched/x.txt)"
rm out.*

# A lock whose owner has died is taken over; a live one is waited for.
new_checkout
mkdir .connect-patched.lock
sh -c 'echo "$$" > .connect-patched.lock/pid'
check "a lock whose process has exited is taken over" "0 rebuilt" \
  "$(PATCH_CONNECT_LOCK_TIMEOUT=5 run)"
sleep 30 &
holder=$!
mkdir .connect-patched.lock
echo "$holder" > .connect-patched.lock/pid
check "a held lock times out" "1 failed" "$(PATCH_CONNECT_LOCK_TIMEOUT=1 run)"
check "a timed-out run keeps the other run's lock" "$holder" "$(cat .connect-patched.lock/pid)"
kill "$holder"
wait "$holder" 2>/dev/null || true
rm -rf .connect-patched.lock

# A dead owner whose pid file cannot be renamed aside: the lock directory is
# not writable, so the takeover fails on every attempt. The run must fall
# through to the deadline and exit, not spin on the retry. The checkout is
# unwritable too, so a takeover that wrongly succeeded could not have built
# the copy either; the timeout message pins the path that failed.
new_checkout
mkdir .connect-patched.lock
sh -c 'echo "$$" > .connect-patched.lock/pid'
if [ "$(id -u)" = 0 ]; then
  # Root ignores the write bits, so the takeover would succeed and the
  # check would fail for the wrong reason.
  echo "skip  a takeover that cannot rename the pid file is still subject to the deadline (running as root)"
else
  chmod a-w . .connect-patched.lock
  rc=0
  out="$(PATCH_CONNECT_LOCK_TIMEOUT=2 "$SCRIPT" 2>&1)" || rc=$?
  check "a takeover that cannot rename the pid file is still subject to the deadline" \
    "1 1" "$rc $(grep -c 'still held by process' <<< "$out")"
  chmod u+w . .connect-patched.lock
fi

# A lock whose pid is missing or empty comes from a run killed between the
# mkdir and the pid write, or from one that has not written it yet: it is
# waited for a grace period and then taken over, leaving nothing behind.
new_checkout
mkdir .connect-patched.lock
check "a lock whose pid file is missing is taken over after the grace period" \
  "0 rebuilt" "$(PATCH_CONNECT_LOCK_GRACE=1 PATCH_CONNECT_LOCK_TIMEOUT=5 run)"
check "the takeover leaves no lock or stale lock directory behind" "" \
  "$(ls -d .connect-patched.lock* 2>/dev/null || true)"

# A pid-less lock younger than the grace is waited for, and left exactly as
# it was: no pid file is written into it by the waiting run.
mkdir .connect-patched.lock
check "a pid-less lock younger than the grace is waited for, not taken over" \
  "1 failed" "$(PATCH_CONNECT_LOCK_GRACE=5 PATCH_CONNECT_LOCK_TIMEOUT=2 run)"
check "the waiting run leaves the pid-less lock in place" "yes" \
  "$([ -d .connect-patched.lock ] && [ ! -e .connect-patched.lock/pid ] && echo yes)"
rm -rf .connect-patched.lock

# A pid appearing restarts the grace: a waiter that has seen an owner drops
# its seen marker, so a later pid-less state — a takeover's write window, say
# — waits the full grace again instead of claiming at once on a stale marker.
new_checkout
mkdir .connect-patched.lock
sleep 30 &
holder=$!
PATCH_CONNECT_LOCK_GRACE=5 PATCH_CONNECT_LOCK_TIMEOUT=60 "$SCRIPT" > out.marker 2>&1 &
waiter=$!
sleep 2
echo "$holder" > .connect-patched.lock/pid
sleep 3
check "a waiter that has seen a pid gives up its grace marker" "yes" \
  "$([ ! -e .connect-patched.lock/seen.$waiter ] && echo yes)"
kill "$holder"
wait "$holder" 2>/dev/null || true
wrc=0
wait "$waiter" || wrc=$?
check "the waiter recovers and rebuilds, leaving no lock behind" "0 yes" \
  "$wrc $([ ! -e .connect-patched.lock ] && echo yes)"
rm out.marker

# An empty pid file is a token the in-place claim cannot take: the O_EXCL
# create refuses to clobber the file. After the grace the run must keep
# falling through to the deadline instead of spinning on the failed claim,
# and it must not touch the token it cannot take.
mkdir .connect-patched.lock
: > .connect-patched.lock/pid
check "a lock whose empty pid file cannot be claimed is waited for until the deadline" \
  "1 failed yes" \
  "$(PATCH_CONNECT_LOCK_GRACE=1 PATCH_CONNECT_LOCK_TIMEOUT=2 run) $([ -f .connect-patched.lock/pid ] && [ ! -s .connect-patched.lock/pid ] && echo yes)"
rm -rf .connect-patched.lock

# A git repository the script must not fall through to when the copy has no
# .git: GIT_DIR in the environment points at the checkout's.
new_checkout
before="$(parent_state)"
GIT_DIR="$PWD/.git" "$SCRIPT" > /dev/null
check "a run with GIT_DIR set does not touch the checkout's repository" "$before" "$(parent_state)"

new_checkout
rm patches/*.patch
check "no patches fails" "1 failed" "$(run)"

exit "$FAILED"
