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
# this script. A later run keeps the copy while that hash matches and its
# tree is clean, and it keeps the side modfile and sum file only while their
# bytes match what this go.mod and go.sum generate: a side file that is
# missing, half-written or wrong is regenerated, without rebuilding a copy
# that is still current, so a second make target does not delete a copy a
# build is using. A changed input or an edited file rebuilds the copy, and so
# does a git status that fails: a corrupt index can leave git log working
# while status fails with no porcelain output, which must not read as a
# clean tree. make build embeds the commit's hash in the binary, and
# verify-patched.sh compares the two.
#
# A run holds the lock directory $CONNECT_VENDOR.lock, so concurrent runs take
# turns: the run that creates the lock also writes its pid file in one O_EXCL
# open, which the kernel grants to exactly one run even where a non-GNU mkdir
# wrongly reports success for a directory another run just created. Whoever
# holds $LOCK/pid holds the lock; the directory itself is only ever renamed or
# removed by its owner, so a waiter can never act on a lock that another run
# recreated after it. A waiter that finds a dead owner takes the lock over IN
# PLACE: it renames the owner's pid file aside (mv is atomic, so of the
# waiters that saw the same dead owner only one wins), checks that the
# renamed file still names the owner it observed and only then writes its own
# pid file back in one O_EXCL open; while the waiter holds the only pid file
# no other run can create one (the gate's mkdir fails for everyone), so the
# takeover cannot be raced. A run killed mid-takeover puts the pid file back
# from the EXIT trap, so the lock never loses its token. A lock whose pid
# was never written (a run killed between the mkdir and the pid write, or one
# that has not written it yet) is claimed the same way after
# PATCH_CONNECT_LOCK_GRACE seconds: exactly one waiter's O_EXCL create wins,
# so a live run, which writes its pid far within that, is not raced. A
# takeover that fails (a lock directory that cannot be written) and a live
# lock are both waited for until PATCH_CONNECT_LOCK_TIMEOUT, which the loop
# applies after every failed attempt: it never spins on one. The run builds
# the new copy in a temporary sibling directory, writes the side modfile and
# sum file, commits the copy and only then moves it into place, so an
# interrupted run never leaves a copy that a later run reuses. If a patch
# does not apply, the partly patched copy is moved into place without a
# commit, for fixing the patch (see patches/README.md), and the next run rebuilds
# it.
#
# CONNECT_SRC skips the module download and copies that directory instead (for
# the tests). PATCH_CONNECT_LOCK_TIMEOUT is how many seconds a run waits for
# the lock (default 600). PATCH_CONNECT_LOCK_GRACE is how many seconds a run
# waits for the pid of a lock that has none before taking it over (default
# 10). Every go command runs with GOWORK=off, so a go.work above the checkout
# is never seen: in workspace mode go refuses the -modfile side modfile and
# resolves modules against the workspace instead of this checkout.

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
snap=""
cleanup() {
  if [ -n "$work" ]; then rm -rf "$work"; fi
  if [ -n "$snap" ]; then rm -rf "$snap"; fi
  rm -f "$PATCHED_MODFILE.tmp.$$" "$PATCHED_SUMFILE.tmp.$$"
  if [ -e "$LOCK/pid.stale.$$" ]; then
    if [ ! -e "$LOCK/pid" ]; then
      # Killed mid-takeover while holding the only pid file: put it back, so
      # the lock keeps its token. A dead owner's file is harmless there: the
      # next waiter's dead-owner path takes the lock over again. If the lock
      # directory is gone, its owner removed the file with it.
      mv "$LOCK/pid.stale.$$" "$LOCK/pid" 2>/dev/null || rm -f "$LOCK/pid.stale.$$"
    else
      rm -f "$LOCK/pid.stale.$$"
    fi
  fi
  if [ -n "$locked" ]; then rm -rf "$LOCK"; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# The gate is the mkdir: a single atomic operation on every filesystem,
# macOS included. Some non-GNU mkdir builds (uutils coreutils 0.10 at least)
# still return 0 for a directory another run created a moment ago, which
# would let two runs in. The pid file decides: bash creates it with one
# O_EXCL open, which the kernel grants to exactly one run, so a run that
# loses that race waits like any other. The takeover happens IN PLACE, on
# the pid file, never on the lock directory: whoever holds $LOCK/pid holds
# the lock, and a directory rename could act on a lock another waiter has
# recreated after observing the same dead owner, while the pid file an
# atomic rename moves aside is exactly the one that was observed. The
# rename is verified against that observation before the claim, and while
# the waiter holds the only pid file no other run can create one (the
# gate's mkdir fails for everyone), so the claim cannot be raced. A lock
# whose pid never arrived (a run killed between the mkdir and the pid
# write, or one that has not written it yet) is claimed after LOCK_GRACE
# seconds: the seen.$$ marker inside the lock holds when this run first saw
# it, so the grace restarts when the state changes, and exactly one
# waiter's O_EXCL create wins. Every attempt that does not end in a break
# falls through to the deadline check, so a takeover that cannot proceed
# (a lock directory without write permission, say) is waited for, not spun
# on. A live lock is waited for until LOCK_TIMEOUT.
deadline=$(($(date +%s) + LOCK_TIMEOUT))
until mkdir "$LOCK" 2>/dev/null && (set -o noclobber; echo "$$" > "$LOCK/pid"); do
  owner="$(cat "$LOCK/pid" 2>/dev/null || true)"
  # A pid means the lock has an owner again: drop any grace marker from an
  # earlier pid-less period, so a later one waits the full grace again. A
  # takeover holds the lock pid-less for a moment, and a stale marker must
  # not let a waiter claim in that window.
  if [ -n "$owner" ]; then rm -f "$LOCK/seen.$$"; fi
  if [ -n "$owner" ] && ! kill -0 "$owner" 2>/dev/null && ! ps -p "$owner" > /dev/null 2>&1; then
    # A dead owner: rename its pid file aside. Of the waiters that observed
    # this owner only one wins the rename; the losers fall through and wait.
    if mv "$LOCK/pid" "$LOCK/pid.stale.$$" 2>/dev/null; then
      if [ "$(cat "$LOCK/pid.stale.$$" 2>/dev/null || true)" = "$owner" ]; then
        # The token names the owner we observed, so the lock is ours: write
        # our own pid file in place. No other run can create it while we hold
        # the only pid file; if the write loses a race anyway (the lock was
        # claimed around us), drop the dead owner's token and wait like any
        # other loser instead of dying mid-takeover.
        if (set -o noclobber; echo "$$" > "$LOCK/pid"); then
          echo "patch-connect: taking over the lock of process $owner, which has exited" >&2
          rm -f "$LOCK/pid.stale.$$"
          break
        fi
        rm -f "$LOCK/pid.stale.$$"
      fi
      # The pid file was recreated with a live owner's pid while we were
      # looking at it: put it back and wait. If the directory is gone, its
      # owner exited and removed it, and the file went with it.
      mv "$LOCK/pid.stale.$$" "$LOCK/pid" 2>/dev/null || rm -f "$LOCK/pid.stale.$$"
    fi
  elif [ -z "$owner" ]; then
    seen="$LOCK/seen.$$"
    first="$(cat "$seen" 2>/dev/null || true)"
    if [ -z "$first" ]; then
      date +%s > "$seen" 2>/dev/null || true
    fi
    if [ -n "$first" ] && [ "$(($(date +%s) - first))" -ge "$LOCK_GRACE" ]; then
      # A pid-less lock after the grace: claim it in place. Exactly one
      # waiter's O_EXCL create wins; the losers fall through and wait.
      if (set -o noclobber; echo "$$" > "$LOCK/pid"); then
        echo "patch-connect: taking over the lock of a run that wrote no pid" >&2
        break
      fi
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

# The patches are snapshotted once, after the lock: the stamp is computed
# from the snapshot and the patches are applied from it, so a patch edited
# between the two would otherwise go into the copy unhashed. No test can
# force such a mid-run edit. The absolute path is because git apply runs with
# -C "$copy", where a relative path would name a file inside the copy. The
# assignment is split so a failed mktemp aborts before snap is set: on bash
# builds where cd "" is a silent no-op, one nested assignment would leave
# snap holding the checkout, which the EXIT trap would then delete.
snap="$(mktemp -d "$CONNECT_VENDOR.tmp.XXXXXX")"
snap="$(cd "$snap" && pwd)"
for p in "${patches[@]}"; do
  cp "$p" "$snap/${p##*/}"
done

# The patch names are part of the hash, so a renamed patch counts too.
stamp="$(
  {
    cat go.mod go.sum "${BASH_SOURCE[0]}"
    for p in "${patches[@]}"; do
      echo "== ${p##*/}"
      cat "$snap/${p##*/}"
    done
  } | git hash-object --stdin
)"

# The expected side modfile, built once per run: the reuse comparison, the
# repair below and the rebuild all use it. go mod edit writes the replace on
# its own line, or inside a replace block when go.mod has other replaces.
cp go.mod "$PATCHED_MODFILE.tmp.$$"
GOWORK=off GOFLAGS= go mod edit -replace "$CONNECT_PKG=./$CONNECT_VENDOR" "$PATCHED_MODFILE.tmp.$$"

# Installs the side modfile (built above) and the sum file from go.sum.
install_side_files() {
  cp go.sum "$PATCHED_SUMFILE.tmp.$$"
  mv "$PATCHED_SUMFILE.tmp.$$" "$PATCHED_SUMFILE"
  mv "$PATCHED_MODFILE.tmp.$$" "$PATCHED_MODFILE"
}

if [ -d "$CONNECT_VENDOR/.git" ] &&
  [ "$(vgit "$CONNECT_VENDOR" log -1 --format=%s 2>/dev/null)" = "$stamp" ]; then
  # A failed git status counts as not clean: a corrupt index can leave git
  # log working while status fails with no porcelain output.
  tree="$(vgit "$CONNECT_VENDOR" status --porcelain --ignored --untracked-files=all)" || tree=dirty
  if [ -z "$tree" ]; then
    if cmp -s "$PATCHED_MODFILE.tmp.$$" "$PATCHED_MODFILE" &&
      cmp -s go.sum "$PATCHED_SUMFILE"; then
      echo "$CONNECT_VENDOR is current"
      exit 0
    fi
    # Only the side files are wrong, and the copy is current: regenerate them
    # in place and keep the copy, whose commit (and every binary built
    # against it) stays valid.
    install_side_files
    echo "regenerated the side modfile and sum file; $CONNECT_VENDOR is current"
    exit 0
  fi
fi

if [ -n "${CONNECT_SRC:-}" ]; then
  src="$CONNECT_SRC"
else
  GOWORK=off GOFLAGS= go mod download "$CONNECT_PKG"
  src="$(GOWORK=off GOFLAGS= go list -m -f '{{.Dir}}' "$CONNECT_PKG")"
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
  if ! vgit "$copy" apply -p1 "$snap/${p##*/}"; then
    install_copy
    echo "patch-connect: ${p##*/} does not apply; $CONNECT_VENDOR holds the patches before it" >&2
    exit 1
  fi
done

install_side_files

# -f: files the module's own .gitignore matches are part of the tree too.
vgit "$copy" add -A -f
vgit "$copy" commit -q --no-verify -m "$stamp"
install_copy
echo "patched $CONNECT_PKG -> ./$CONNECT_VENDOR; the committed go.mod is unchanged"
