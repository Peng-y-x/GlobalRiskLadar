#!/usr/bin/env bash
# Safe to run while the export is in progress. Never starts a second exporter.
set -euo pipefail
umask 077
src=$(cd "$(dirname "$0")" && pwd)
base="$HOME/global-risk-radar"
shopt -s nullglob
directories=("$base"/closeout-p1-*/bronze-v0)
if [[ $# == 1 ]]; then dest=$1
elif [[ ${#directories[@]} == 1 ]]; then dest=${directories[0]}
else echo "Supply the exact snapshot directory" >&2; exit 2
fi
work=$(dirname "$dest")
test -d "$dest" && test -e "$work/snapshot.log"
date -u '+%FT%TZ'
tail -n 3 "$work/snapshot.log"
echo "Reopened releases: $(find "$dest" -name snapshot.json -type f | wc -l) / 1189"
du -sh "$dest"
if [[ ! -f "$dest/verified.json" ]]; then
  if flock -n "$dest/.lock" true; then
    echo 'A10_INCOMPLETE inspect snapshot.log before resuming'
    exit 1
  fi
  echo 'A10_RUNNING'
  exit 3
fi
python3 - "$dest" <<'PY'
import hashlib, json, sys
from pathlib import Path
root=Path(sys.argv[1])
s=json.loads((root/"verified.json").read_text())
expected=json.loads((root/"closeout/summary.json").read_text())
table=(root/"receipts.sha256").read_bytes()
if not (s["seal"]=="b1cf5d6ed972b9aa20804d6b3b82ef10872223a08caf19d836237faf11b32fd8"
        and s["seal"]==hashlib.sha256(table).hexdigest() and len(table.splitlines())==s["releases"]==1189
        and s["rows"]==expected["total_rows"]==452939604 and s["zips"]==201743
        and s["parts"]==9116 and s["parquet_bytes"]==179426353662):
    raise ValueError("Snapshot summary mismatch")
for line in table.decode().splitlines():
    sha,name=line.split()
    if hashlib.sha256((root/name).read_bytes()).hexdigest()!=sha:
        raise ValueError(name)
print("SEAL_OK",json.dumps(s,sort_keys=True))
PY
bash "$src/team_db.sh" check 1
if [[ ${GRR_SAMPLE_RESTORE:-0} == 1 ]]; then
  python3 - "$dest" <<'PY_SAMPLE'
from pathlib import Path
import hashlib, json, sys
import pyarrow.parquet as pq
for family in ("core","gkg"):
    directory=Path(sys.argv[1])/family/"20240325"
    rows=0
    for part in sorted((directory/"bronze_records").glob("*.parquet")):
        for batch in pq.ParquetFile(part).iter_batches(batch_size=256,columns=["raw_payload","payload_sha256"]):
            for raw,expected in zip(*batch.columns):
                if hashlib.sha256(raw.as_py()).hexdigest()!=expected.as_py():
                    raise ValueError(str(part))
            rows+=batch.num_rows
    if not rows or rows!=json.loads((directory/"release.json").read_bytes())["rows_accepted"]:
        raise ValueError(family)
    print("PAYLOAD_OK",family,"20240325",rows)
PY_SAMPLE
fi
