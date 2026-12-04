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

# Tests for retry.sh with a command that fails a given number of times.
# Runnable locally:
#   .github/scripts/retry.test.sh

set -euo pipefail

SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/retry.sh"
ROOT="$(mktemp -d)"
trap 'rm -rf "$ROOT"' EXIT
FAILED=0
export RETRY_WAIT=0

# A command that fails with exit code 7 the first $1 times it runs.
cat > "$ROOT/flaky" <<'SH'
#!/usr/bin/env bash
n="$(cat "$COUNTER" 2>/dev/null || echo 0)"
echo $((n + 1)) > "$COUNTER"
[ "$n" -ge "$1" ] || exit 7
SH
chmod +x "$ROOT/flaky"

# Runs retry.sh on flaky $1; prints the exit code, the number of runs and the
# number of warning and error annotations.
run() {
  export COUNTER="$ROOT/counter"
  rm -f "$COUNTER"
  local rc=0 out
  out="$("$SCRIPT" "$ROOT/flaky" "$1" 2>&1)" || rc=$?
  echo "$rc $(cat "$COUNTER") $(printf '%s\n' "$out" | grep -c '^::warning::') $(printf '%s\n' "$out" | grep -c '^::error::')"
}

check() {
  if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: want '$2', got '$3'"; FAILED=1; fi
}

check "a command that succeeds runs once, without a warning" "0 1 0 0" "$(run 0)"
check "a command that fails once is retried and warns twice" "0 2 2 0" "$(run 1)"
check "a command that fails twice succeeds on the third attempt" "0 3 3 0" "$(run 2)"
check "a command that always fails stops after three attempts with its exit code" "7 3 2 1" "$(run 5)"
check "RETRY_ATTEMPTS sets the number of attempts" "7 5 4 1" "$(RETRY_ATTEMPTS=5 run 9)"
check "no command is a usage error" "2" "$(rc=0; "$SCRIPT" > /dev/null 2>&1 || rc=$?; echo "$rc")"

exit "$FAILED"
