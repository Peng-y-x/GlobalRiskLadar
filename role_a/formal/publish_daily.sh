#!/bin/bash
set -eu
cd "$(dirname "$0")"
exec 9>publish.lock
flock -n 9
P="$HOME/global-risk-radar/pilot/run-gg2dpjlc"
J="$P/deps/delta-spark_2.12-3.3.3.jar,$P/deps/delta-storage-3.3.3.jar"
unset CLASSPATH
failures=0
while [[ ! -e PAUSE ]]; do
 mapfile -t queue < <(python3 -c 'from pathlib import Path
q=[p for p in Path("ready").glob("*/*.json") if not Path("published",p.parent.name,p.name).exists()]
for p in sorted(q,key=lambda p:p.stat().st_mtime)[:12]:print(p)')
 if (( ${#queue[@]} == 0 )); then
   if grep -q STAGING_COMPLETE stage.log; then echo FINISHED;exit 0;fi
   sleep 60;continue
 fi
 date -u; echo "PUBLISH ${queue[*]}"
 if spark-submit --master yarn --deploy-mode client --num-executors 2 --executor-cores 1 --driver-memory 768m --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=2 --executor-memory 2g --conf spark.dynamicAllocation.enabled=false --conf spark.sql.shuffle.partitions=8 --conf spark.databricks.delta.snapshotPartitions=2 --conf spark.ui.showConsoleProgress=false --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --jars "$J" publish_daily.py "${queue[@]}"
 then
  failures=0
  sleep 240
 else
  failures=$((failures+1))
  echo "Spark batch interrupted; rechecking committed releases ($failures/4)"
  if ((failures>=4)); then exit 1; fi
  sleep 120
 fi
done
