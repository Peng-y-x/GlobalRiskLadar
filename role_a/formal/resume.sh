#!/bin/bash
set -eu
cd "$(dirname "$0")"
if test -e PAUSE; then echo 'PAUSE present'; exit 1; fi
exec 8>resume.lock
flock -n 8
start(){
  local name=$1
  shift
  if [[ -f "$name.pid" ]] && kill -0 "$(cat "$name.pid")" 2>/dev/null; then echo "$name already active"; return; fi
  nohup nice -n 10 "$@" >>"$name.log" 2>&1 </dev/null 8>&- &
  echo $! >"$name.pid"
  echo "$name started $!"
}
for k in core gkg; do
 if ! grep -q ' COMPLETE ' "$k.log"; then start "$k" python3 -u collect.py "$k"; fi
done
export CLASSPATH="$(hadoop classpath --glob)"
if ! grep -q STAGING_COMPLETE stage.log; then start stage python3 -u stage_daily.py; fi
if ! grep -q '^FINISHED' publish.log; then start publish bash publish_daily.sh; fi
