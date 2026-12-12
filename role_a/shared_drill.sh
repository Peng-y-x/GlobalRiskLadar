#!/usr/bin/env bash
# Run as P1 after shared_feed.py replay RUN_ID --drill
set -euo pipefail
umask 077
src=$(cd "$(dirname "$0")" && pwd)
id=${1:-a09}
query=${2:-recovery-v1}
[[ "$id" =~ ^[a-z0-9-]+$ && "$query" =~ ^[a-z0-9-]+$ ]]
log="run-$id/$query"
test -s "run-$id/READY.json"
test -s "run-$id/expected.json"
mkdir "$log"
job=(python3 -u "$src/shared_yarn.py" --source "replay-$id" --query "$query")
if "${job[@]}" --fail-after-merge >"$log/interrupt.log" 2>&1; then
  echo "Expected an intentional failure" >&2
  exit 1
fi
grep -q 'RuntimeError: DRILL_POST_MERGE_PRE_CHECKPOINT' "$log/interrupt.log"
echo POST_MERGE_STOP_OK
"${job[@]}" >"$log/restart.log" 2>&1
grep SHARED_YARN_OK "$log/restart.log"
"${job[@]}" --verify "run-$id/expected.json" >"$log/verify.log" 2>&1
grep STREAM_RECONCILED "$log/verify.log"
grep -hoE 'application_[0-9]+_[0-9]+' "$log"/*.log | sort -u
