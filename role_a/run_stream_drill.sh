#!/usr/bin/env bash
set -euo pipefail
src=$(cd "$(dirname "$0")" && pwd)
cd "$WORK"
python3 - "$PILOT" <<'PY'
import sys,zipfile
from pathlib import Path
p=Path(sys.argv[1])
manifest=[s for s in (p/"backfill-20240325.txt").read_text().splitlines() if s.split()[-1].split("/")[-1][:14] < "20240325011500"]
assert len(manifest)==10
with zipfile.ZipFile("drill-input.zip","w") as z:
    z.writestr("manifest.txt","\n".join(manifest)+"\n")
    for line in manifest:
        name=line.split()[-1].split("/")[-1]
        z.write(p/"backfill-input"/"20240325"/name,name)
PY
root=/user/$(whoami)/global-risk-radar/releases/$(basename "$WORK")/stream-$(date +%s)
tar chzf "$WORK/course-kafka.tgz" -C /usr/lib/kafka bin libs
files=$(printf '%s,' "$PILOT"/stream-deps/*.jar "$PILOT"/deps/delta*.jar "$src/stream.py" "$src/verify_stream.py" "$WORK/drill-input.zip")
if [[ -f "$WORK/live-drill.zip" ]]; then files+="$WORK/live-drill.zip,"; fi
spark-submit --master yarn --deploy-mode client --conf spark.dynamicAllocation.enabled=false --conf spark.task.maxFailures=1 \
  --num-executors 1 --executor-cores 1 --executor-memory 1g --conf spark.executor.memoryOverhead=3g --driver-memory 1g \
  --archives "$WORK/course-kafka.tgz#course-kafka" --py-files "$PILOT/deps/kafka_client.zip,$src/bronze.py,$src/producer.py" --files "${files%,}" "$src/stream_drill.py" "$root"
