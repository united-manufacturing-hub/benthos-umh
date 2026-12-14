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

# Tests for verify-patched.sh on tiny binaries that import a local stand-in for
# the Connect module, built the ways a real build could go wrong. Needs go.
# Runnable locally:
#   scripts/verify-patched.test.sh

set -euo pipefail

SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/verify-patched.sh"
ROOT="$(mktemp -d)"
trap 'rm -rf "$ROOT"' EXIT
FAILED=0
export GOFLAGS= GOWORK=off GOPROXY=off CGO_ENABLED=0
unset GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL EMAIL
export HOME="$ROOT/home" GIT_CONFIG_NOSYSTEM=1
mkdir -p "$HOME"

cd "$ROOT"
# The fixture root is a git repository with a commit, as benthos-umh is around
# the real copy, so a git command that searches upwards from the copy finds it.
git init -q
git -c user.name=t -c user.email=t@localhost -c commit.gpgsign=false commit -q --allow-empty -m outer
for dir in .connect-patched other; do
  mkdir "$dir"
  printf 'module github.com/redpanda-data/connect/v4\n\ngo 1.22\n' > "$dir/go.mod"
  printf 'package connect\n\nfunc Name() string { return "%s" }\n' "$dir" > "$dir/connect.go"
done
cat > go.mod <<'EOF'
module example.com/m

go 1.22

require github.com/redpanda-data/connect/v4 v4.118.0
EOF
cat > main.go <<'EOF'
package main

import connect "github.com/redpanda-data/connect/v4"

var connectPatchedCommit string

func main() { println(connect.Name()) }
EOF
cp go.mod go.patched.mod
go mod edit -replace github.com/redpanda-data/connect/v4=./.connect-patched go.patched.mod
go mod edit -replace github.com/redpanda-data/connect/v4=./other go.mod

# The copy is a git repository with one commit, as patch-connect.sh leaves it.
cgit() {
  git -C .connect-patched --git-dir=.git --work-tree=. -c user.name=t -c user.email=t@localhost \
    -c commit.gpgsign=false "$@"
}
cgit init -q
cgit add -A
cgit commit -qm stamp
commit="$(cgit rev-parse HEAD)"

# Builds bin/$1 with the remaining arguments as go build flags.
build() {
  local name="$1"
  shift
  mkdir -p bin
  go build "$@" -o "bin/$name" .
}

stamp="-X main.connectPatchedCommit=$commit"
build patched -modfile=go.patched.mod -tags=connect_patched -ldflags="-s -w $stamp -X main.other=x"
build more-tags -modfile=go.patched.mod -tags=netgo,connect_patched,osusergo -ldflags="$stamp"
build equals-form -modfile=go.patched.mod -tags=connect_patched -ldflags="-X=main.connectPatchedCommit=$commit"
GOOS=windows GOARCH=arm64 build cross.exe -modfile=go.patched.mod -tags=connect_patched -ldflags="-s -w $stamp"
build no-tag -modfile=go.patched.mod -ldflags="$stamp"
build similar-tag -modfile=go.patched.mod -tags=connect_patched_not -ldflags="$stamp"
build other-replace -tags=connect_patched -ldflags="$stamp"
build no-stamp -modfile=go.patched.mod -tags=connect_patched -ldflags="-s -w"
build similar-var -modfile=go.patched.mod -tags=connect_patched \
  -ldflags="-X main.connectPatchedCommitX=$commit"

run() {
  local rc=0
  "$SCRIPT" "$1" > /dev/null 2>&1 || rc=$?
  echo "$rc"
}

# Runs the script and prints what it reports on stderr.
why() {
  "$SCRIPT" "$1" 2>&1 > /dev/null || true
}

check() {
  if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: want '$2', got '$3'"; FAILED=1; fi
}

check "a patched build passes" 0 "$(run bin/patched)"
check "a patched build with more tags passes" 0 "$(run bin/more-tags)"
check "a patched cross-compiled build passes" 0 "$(run bin/cross.exe)"
check "a build without the tag fails" 1 "$(run bin/no-tag)"
check "a build with a tag that only starts with connect_patched fails" 1 "$(run bin/similar-tag)"
check "a build that replaces Connect with another directory fails" 1 "$(run bin/other-replace)"
check "a build with -X=name=value passes" 0 "$(run bin/equals-form)"
check "a build without the commit, or with it set on another variable, fails" "11" \
  "$(run bin/no-stamp)$(run bin/similar-var)"

echo edited > .connect-patched/connect.go
check "a copy edited after the build fails" 1 "$(run bin/patched)"
# Restore the copy for the checks below: they need the copy the binary was
# built against.
cgit checkout -q -- connect.go

echo extra > .connect-patched/extra.go
check "a copy with an untracked file fails" 1 "$(run bin/patched)"
rm .connect-patched/extra.go

# A corrupt index: git log still reads the commit, but git status fails, so
# the copy cannot be checked; the failure must not read as a clean tree.
echo broken > .connect-patched/.git/index
check "a copy whose git status fails is refused with the reason" \
  "verify-patched: bin/patched cannot be checked: git status on .connect-patched failed (run make patch-connect)" \
  "$(why bin/patched)"
# Restore the copy for the checks below: they need the copy the binary was
# built against. A missing index is rebuilt from the commit by git reset.
rm .connect-patched/.git/index
cgit reset -q

# A rebuilt copy, e.g. after a patch changed: the binary has the old commit.
cgit commit -q --allow-empty -m newer
check "a binary built against an earlier copy fails" 1 "$(run bin/patched)"

mv .connect-patched/.git git-moved
check "a copy without its git repository fails, without reading the repository around it" \
  "verify-patched: bin/patched cannot be checked: .connect-patched has no commit (run make patch-connect)" \
  "$(why bin/patched)"
mv git-moved .connect-patched/.git

rm -rf .connect-patched
check "a missing copy fails" 1 "$(run bin/patched)"

exit "$FAILED"
