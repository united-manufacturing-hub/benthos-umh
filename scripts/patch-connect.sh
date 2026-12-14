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

# Copies the pinned Redpanda Connect module into $CONNECT_VENDOR, applies every
# $PATCH_DIR/*.patch in name order and writes a side modfile that replaces the
# module with the copy. The committed go.mod never changes. `make patch-connect`
# runs it from the repository root.
#
# The copy is a throwaway git repository. Its one commit holds the patched
# tree, and the commit message is a hash of go.mod, go.sum, the patches and
# this script. A later run keeps the copy while that hash matches, the tree is
# clean and the side modfile replaces Connect with the copy, so a second make
# target does not delete a copy a build is using. A changed input, an edited
# file or a half-written side modfile rebuilds it. make build embeds the
# commit's hash in the binary, and verify-patched.sh compares the two.
#
# A run holds the lock directory $CONNECT_VENDOR.lock, so concurrent runs take
# turns: the run that creates the lock also writes its pid file in one O_EXCL
# open, which the kernel grants to exactly one run even where a non-GNU mkdir
# wrongly reports success for a directory another run just created. A lock
# whose owner has died is taken over, and so is a lock whose pid was never
# written (a run killed between the mkdir and the pid write, or one that has
# not written it yet): after PATCH_CONNECT_LOCK_GRACE seconds without a pid,
# so a live run, which writes its pid far within that, is not raced.
# The taker renames the lock away before removing it; mv is atomic, so of the
# waiters that saw the same dead owner only one wins, and no waiter can remove
# the fresh lock of another. A live lock is waited for until
# PATCH_CONNECT_LOCK_TIMEOUT. The run builds the new copy in a temporary
# sibling directory, writes the side modfile and sum file, commits the copy and
# only then moves it into place, so an interrupted run never leaves a copy that
# a later run reuses. If a patch does not apply, the partly patched copy is
# moved into place without a commit, for fixing the patch (see CLAUDE.md), and
# the next run rebuilds it.
#
# CONNECT_SRC skips the module download and copies that directory instead (for
# the tests). PATCH_CONNECT_LOCK_TIMEOUT is how many seconds a run waits for
# the lock (default 600). PATCH_CONNECT_LOCK_GRACE is how many seconds a run
# waits for the pid of a lock that has none before taking it over (default
# 10).

set -euo pipefail
export LC_ALL=C
# git must only ever see the throwaway repository, never the one around it.
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_COMMON_DIR \
  GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_NAMESPACE

CONNECT_PKG="${CONNECT_PKG:-github.com/redpanda-data/connect/v4}"
CONNECT_VENDOR="${CONNECT_VENDOR:-.connect-patched}"
PATCHED_MODFILE="${PATCHED_MODFILE:-go.patched.mod}"
PATCHED_SUMFILE="${PATCHED_SUMFILE:-go.patched.sum}"
PATCH_DIR="$(cd "${PATCH_DIR:-patches}" && pwd)"
LOCK_TIMEOUT="${PATCH_CONNECT_LOCK_TIMEOUT:-600}"
LOCK_GRACE="${PATCH_CONNECT_LOCK_GRACE:-10}"
LOCK="$CONNECT_VENDOR.lock"

shopt -s nullglob
patches=("$PATCH_DIR"/*.patch)
if [ "${#patches[@]}" -eq 0 ]; then
  echo "patch-connect: no *.patch files in $PATCH_DIR" >&2
  exit 1
fi

# Runs git in the repository at $1. --git-dir and --work-tree are explicit, so
# git never searches upwards: a missing .git fails instead of falling through
# to the benthos-umh repository. Needs no global identity or config.
vgit() {
  local dir="$1"
  shift
  git -C "$dir" --git-dir=.git --work-tree=. \
    -c user.name=patch-connect -c user.email=patch-connect@localhost \
    -c commit.gpgsign=false -c core.autocrlf=false "$@"
}

locked=""
work=""
cleanup() {
  if [ -n "$work" ]; then rm -rf "$work"; fi
  rm -f "$PATCHED_MODFILE.tmp.$$" "$PATCHED_SUMFILE.tmp.$$"
  rm -rf "$LOCK.stale.$$"
  if [ -n "$locked" ]; then rm -rf "$LOCK"; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Takes the lock over: renames it, then removes the renamed directory. mv is
# atomic, so of the waiters that all saw the same dead or pid-less owner only
# one wins the rename; the losers' mv fails (another waiter has taken the lock
# over and will write its own pid into a fresh one) and they just try again,
# never removing a lock another run holds. A run killed between the mv and the
# rm leaves $LOCK.stale.$$; the EXIT trap removes it.
takeover() {
  if mv "$LOCK" "$LOCK.stale.$$" 2>/dev/null; then
    echo "patch-connect: taking over the lock of $1" >&2
    rm -rf "$LOCK.stale.$$"
  fi
}

# The gate is the mkdir: a single atomic operation on every filesystem,
# macOS included. Some non-GNU mkdir builds (uutils coreutils 0.10 at least)
# still return 0 for a directory another run created a moment ago, which
# would let two runs in. The pid file decides: bash creates it with one
# O_EXCL open, which the kernel grants to exactly one run, so a run that
# loses that race waits like any other. A lock whose owner has died is taken
# over at once. A lock whose pid never arrived (a run killed between the
# mkdir and the pid write, or one that has not written it yet) is taken over
# after LOCK_GRACE seconds: the seen.$$ marker inside the lock holds when
# this run first saw it, so the grace restarts when another waiter takes the
# lock over and recreates it. A live lock is waited for until LOCK_TIMEOUT.
deadline=$(($(date +%s) + LOCK_TIMEOUT))
until mkdir "$LOCK" 2>/dev/null && (set -o noclobber; echo "$$" > "$LOCK/pid"); do
  owner="$(cat "$LOCK/pid" 2>/dev/null || true)"
  if [ -n "$owner" ] && ! kill -0 "$owner" 2>/dev/null && ! ps -p "$owner" > /dev/null 2>&1; then
    takeover "process $owner, which has exited"
    continue
  fi
  if [ -z "$owner" ]; then
    seen="$LOCK/seen.$$"
    first="$(cat "$seen" 2>/dev/null || true)"
    if [ -z "$first" ]; then
      date +%s > "$seen" 2>/dev/null || true
    fi
    if [ -n "$first" ] && [ "$(($(date +%s) - first))" -ge "$LOCK_GRACE" ]; then
      takeover "a run that wrote no pid"
      continue
    fi
  fi
  if [ "$(date +%s)" -ge "$deadline" ]; then
    echo "patch-connect: $LOCK is still held by process ${owner:-unknown} after ${LOCK_TIMEOUT}s." >&2
    echo "patch-connect: if no other patch-connect is running, remove $LOCK and try again." >&2
    exit 1
  fi
  sleep 1
done
locked=1

# The patch names are part of the hash, so a renamed patch counts too.
stamp="$(
  {
    cat go.mod go.sum "${BASH_SOURCE[0]}"
    for p in "${patches[@]}"; do
      echo "== ${p##*/}"
      cat "$p"
    done
  } | git hash-object --stdin
)"
# go mod edit writes the replace on its own line, or inside a replace block
# when go.mod has other replaces.
has_replace() {
  awk -v want="$CONNECT_PKG => ./$CONNECT_VENDOR" '
    { sub(/^[ \t]*(replace[ \t]+)?/, ""); sub(/[ \t]+$/, "") }
    $0 == want { found = 1 }
    END { exit !found }' "$PATCHED_MODFILE"
}

if [ -f "$PATCHED_SUMFILE" ] && [ -f "$PATCHED_MODFILE" ] &&
  has_replace &&
  [ -d "$CONNECT_VENDOR/.git" ] &&
  [ "$(vgit "$CONNECT_VENDOR" log -1 --format=%s 2>/dev/null)" = "$stamp" ] &&
  [ -z "$(vgit "$CONNECT_VENDOR" status --porcelain --ignored --untracked-files=all)" ]; then
  echo "$CONNECT_VENDOR is current"
  exit 0
fi

if [ -n "${CONNECT_SRC:-}" ]; then
  src="$CONNECT_SRC"
else
  GOFLAGS= go mod download "$CONNECT_PKG"
  src="$(GOFLAGS= go list -m -f '{{.Dir}}' "$CONNECT_PKG")"
fi
if [ -z "$src" ] || [ ! -d "$src" ]; then
  echo "patch-connect: no source directory for $CONNECT_PKG" >&2
  exit 1
fi

echo "patching $CONNECT_PKG into $CONNECT_VENDOR"
# A sibling of $CONNECT_VENDOR, so the final mv stays on one filesystem.
work="$(mktemp -d "$CONNECT_VENDOR.tmp.XXXXXX")"
copy="$work/copy"
mkdir "$copy"
cp -R "$src"/. "$copy"/
chmod -R u+w "$copy"
vgit "$copy" init -q

# Swaps the copy in for the old one.
install_copy() {
  if [ -e "$CONNECT_VENDOR" ]; then mv "$CONNECT_VENDOR" "$work/old"; fi
  mv "$copy" "$CONNECT_VENDOR"
}

for p in "${patches[@]}"; do
  echo "applying ${p##*/}"
  if ! vgit "$copy" apply -p1 "$p"; then
    install_copy
    echo "patch-connect: ${p##*/} does not apply; $CONNECT_VENDOR holds the patches before it" >&2
    exit 1
  fi
done

cp go.mod "$PATCHED_MODFILE.tmp.$$"
go mod edit -replace "$CONNECT_PKG=./$CONNECT_VENDOR" "$PATCHED_MODFILE.tmp.$$"
cp go.sum "$PATCHED_SUMFILE.tmp.$$"
mv "$PATCHED_SUMFILE.tmp.$$" "$PATCHED_SUMFILE"
mv "$PATCHED_MODFILE.tmp.$$" "$PATCHED_MODFILE"

# -f: files the module's own .gitignore matches are part of the tree too.
vgit "$copy" add -A -f
vgit "$copy" commit -q --no-verify -m "$stamp"
install_copy
echo "patched $CONNECT_PKG -> ./$CONNECT_VENDOR; the committed go.mod is unchanged"
