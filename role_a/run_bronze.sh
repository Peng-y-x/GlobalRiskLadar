#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
: "${PILOT:?set PILOT to the Dataproc pilot folder}" "${WORK:?set WORK to a new run folder}"
cd "$WORK"
owner=$(whoami)
release=gdelt-20261128T2300Z-v1
BASE=/user/$owner/global-risk-radar/releases/$(basename "$WORK")
cutoff=2026-11-28T23:15:00Z
mkdir -p logs
if [[ ! -f staging/verified.json ]]; then
  draft=$(mktemp -d "$WORK/staging-draft-XXXXXX")
  python3 "$here/bronze.py" "$PILOT/lastupdate.txt" "$PILOT/sample" "$PILOT/sample.tsv" "$draft/data" "$release" "$(basename "$WORK")"
  mv -T "$draft/data" staging
fi
hdfs dfs -mkdir -p "$BASE"
if ! hdfs dfs -test -e "$BASE/stage"; then
  tmp="$BASE/stage-$(date +%s%N)"
  hdfs dfs -put staging "$tmp"
  hdfs dfs -mv "$tmp" "$BASE/stage"
fi
jars="$PILOT/deps/delta-spark_2.12-3.3.3.jar,$PILOT/deps/delta-storage-3.3.3.jar"
run_job() {
  local scenario=$1 mode=$2
  local options=()
  if [[ "$mode" != normal ]]; then options=(--fault "$mode"); fi
  spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-cores 1 --driver-memory 1g --executor-memory 1g \
    --conf spark.dynamicAllocation.enabled=false --conf spark.sql.shuffle.partitions=2 --conf spark.databricks.delta.snapshotPartitions=2 \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --jars "$jars" \
    "$here/publish.py" "$BASE/stage" "$BASE/$scenario" staging/verified.json "$WORK/$scenario.sqlite" "$cutoff" "${options[@]}"
}
for scenario in clean before after; do
  if [[ "$scenario" != clean ]] && ! hdfs dfs -test -e "$BASE/$scenario/release.json"; then
    if run_job "$scenario" "$scenario" >"logs/$scenario-fault.log" 2>&1; then exit 1; fi
    grep "RuntimeError: INJECTED_${scenario^^}_DELTA" "logs/$scenario-fault.log"
    if [[ "$scenario" == before ]]; then
      if hdfs dfs -test -e "$BASE/before/bronze_records/_delta_log"; then exit 1; fi
    else
      hdfs dfs -test -e "$BASE/after/bronze_records/_delta_log/00000000000000000000.json"
    fi
    python3 -c 'import sqlite3,sys; assert sqlite3.connect(sys.argv[1]).execute("select count(*) from files where version is not null").fetchone()[0]==0' "$WORK/$scenario.sqlite"
  fi
  run_job "$scenario" normal >"logs/$scenario-ok.log" 2>&1
  grep '^BRONZE_OK' "logs/$scenario-ok.log"
done
echo "A05_OK $BASE/clean/release.json"
