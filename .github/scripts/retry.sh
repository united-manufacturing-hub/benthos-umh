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

# Runs a command up to RETRY_ATTEMPTS times (default 3), waiting RETRY_WAIT
# seconds (default 15) after the first failure and twice as long after each
# next one. For what comes from outside the repository, such as module
# downloads. Every retry, and a success after one, is marked on the run with a
# ::warning:: annotation, so a flaky source shows up.
#
# Usage: retry.sh <command> [args...]

set -euo pipefail

attempts="${RETRY_ATTEMPTS:-3}"
delay="${RETRY_WAIT:-15}"
case "$attempts$delay" in
  '' | *[!0-9]*)
    echo "retry.sh: RETRY_ATTEMPTS and RETRY_WAIT must be whole numbers" >&2
    exit 2
    ;;
esac
if [ "$#" -eq 0 ]; then
  echo "usage: retry.sh <command> [args...]" >&2
  exit 2
fi

attempt=1
while :; do
  rc=0
  "$@" || rc=$?
  if [ "$rc" -eq 0 ]; then
    if [ "$attempt" -gt 1 ]; then
      echo "::warning::$* succeeded on attempt $attempt of $attempts"
    fi
    exit 0
  fi
  if [ "$attempt" -ge "$attempts" ]; then
    echo "::error::$* failed $attempts times; the last exit code was $rc"
    exit "$rc"
  fi
  echo "::warning::$* failed with exit code $rc (attempt $attempt of $attempts); retrying in ${delay}s"
  sleep "$delay"
  delay=$((delay * 2))
  attempt=$((attempt + 1))
done
