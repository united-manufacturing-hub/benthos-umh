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

# Fails unless the Go binary $1 was built against the current patched Redpanda
# Connect copy (see patch-connect.sh): its build settings must carry the
# connect_patched tag, the Connect module must be replaced by the copy, and
# the -X value of $CONNECT_COMMIT_VAR in its -ldflags must be the commit of
# $CONNECT_VENDOR, whose tree must still be clean. patch-connect.sh commits the
# copy only after every patch applied, so a half-patched, edited or replaced
# copy fails. An unpatched build compiles, so only this check catches one.
#
# The commit is read from the build settings (go version -m), not from the
# variable's bytes: that works for a binary of any GOOS and GOARCH and does not
# depend on the linker keeping the unused variable. Run it from the directory
# the binary was built in. Go leaves -ldflags out of the build settings when
# -trimpath is set, so a -trimpath build always fails this check.
#
# Usage: verify-patched.sh <binary>

set -euo pipefail
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_COMMON_DIR

CONNECT_PKG="${CONNECT_PKG:-github.com/redpanda-data/connect/v4}"
CONNECT_VENDOR="${CONNECT_VENDOR:-.connect-patched}"
CONNECT_COMMIT_VAR="${CONNECT_COMMIT_VAR:-main.connectPatchedCommit}"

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

# "build -ldflags=..." is quoted when it holds spaces. -X takes "name=value"
# as the next argument or, as -X=name=value, in the same one.
embedded="$(printf '%s\n' "$info" | awk -F'\t' -v var="$CONNECT_COMMIT_VAR" '
  $2 == "build" && $3 ~ /^-ldflags=/ {
    flags = substr($3, 10)
    gsub(/"/, "", flags)
    n = split(flags, args, " ")
    for (i = 1; i <= n; i++) {
      arg = ""
      if (args[i] == "-X" || args[i] == "--X") arg = args[i + 1]
      else if (args[i] ~ /^--?X=/) { arg = args[i]; sub(/^--?X=/, "", arg) }
      if (index(arg, var "=") == 1) value = substr(arg, length(var) + 2)
    }
  }
  END { print value }')"
[ -n "$embedded" ] || fail "has no -X $CONNECT_COMMIT_VAR=<commit> in its -ldflags"

vgit() { git -C "$CONNECT_VENDOR" --git-dir=.git --work-tree=. "$@"; }
current="$(vgit rev-parse -q --verify HEAD 2>/dev/null)" ||
  fail "cannot be checked: $CONNECT_VENDOR has no commit (run make patch-connect)"
[ "$embedded" = "$current" ] ||
  fail "is built against copy $embedded, but $CONNECT_VENDOR is at $current"
# A failed git status must reject the binary: a corrupt index can leave git
# log working while status fails with no porcelain output, which would
# otherwise read as a clean tree. git's own error is dropped: the fail
# message is the whole explanation.
tree="$(vgit status --porcelain --ignored --untracked-files=all 2>/dev/null)" ||
  fail "cannot be checked: git status on $CONNECT_VENDOR failed (run make patch-connect)"
[ -z "$tree" ] ||
  fail "cannot be checked: $CONNECT_VENDOR has edited or untracked files"

echo "$bin is built against patched $CONNECT_PKG ($current)"
