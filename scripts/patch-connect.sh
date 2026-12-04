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
# this script. A later run keeps the copy while that hash matches and the tree
# is clean, so a second make target does not delete a copy a build is using. A
# changed input or an edited file rebuilds it.
#
# CONNECT_SRC skips the module download and copies that directory instead (for
# the tests).

set -euo pipefail
export LC_ALL=C

CONNECT_PKG="${CONNECT_PKG:-github.com/redpanda-data/connect/v4}"
CONNECT_VENDOR="${CONNECT_VENDOR:-.connect-patched}"
PATCHED_MODFILE="${PATCHED_MODFILE:-go.patched.mod}"
PATCHED_SUMFILE="${PATCHED_SUMFILE:-go.patched.sum}"
PATCH_DIR="$(cd "${PATCH_DIR:-patches}" && pwd)"

shopt -s nullglob
patches=("$PATCH_DIR"/*.patch)
if [ "${#patches[@]}" -eq 0 ]; then
  echo "patch-connect: no *.patch files in $PATCH_DIR" >&2
  exit 1
fi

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

# Runs git in the copy without needing a global identity or config.
vgit() {
  git -C "$CONNECT_VENDOR" -c user.name=patch-connect -c user.email=patch-connect@localhost \
    -c commit.gpgsign=false -c core.autocrlf=false "$@"
}

if [ -f "$PATCHED_MODFILE" ] && [ -d "$CONNECT_VENDOR/.git" ] &&
  [ "$(vgit log -1 --format=%s 2>/dev/null)" = "$stamp" ] &&
  [ -z "$(vgit status --porcelain --ignored --untracked-files=all)" ]; then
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
rm -rf "$CONNECT_VENDOR" "$PATCHED_MODFILE" "$PATCHED_SUMFILE"
mkdir -p "$CONNECT_VENDOR"
cp -R "$src"/. "$CONNECT_VENDOR"/
chmod -R u+w "$CONNECT_VENDOR"
vgit init -q
for p in "${patches[@]}"; do
  echo "applying ${p##*/}"
  vgit apply -p1 "$p"
done
# -f: files the module's own .gitignore matches are part of the tree too.
vgit add -A -f
vgit commit -q --no-verify -m "$stamp"

cp go.mod "$PATCHED_MODFILE"
cp go.sum "$PATCHED_SUMFILE"
go mod edit -replace "$CONNECT_PKG=./$CONNECT_VENDOR" "$PATCHED_MODFILE"
echo "patched $CONNECT_PKG -> ./$CONNECT_VENDOR; the committed go.mod is unchanged"
