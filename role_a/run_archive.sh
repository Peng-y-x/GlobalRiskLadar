#!/usr/bin/env bash
set -euo pipefail
src=$(cd "$(dirname "$0")" && pwd)
cd "$WORK"
slug=${GRR_ARCHIVE_NAME:-20240327-first-hour}
[[ "$slug" =~ ^[a-zA-Z0-9_-]+$ ]]
ar="$WORK/$slug"
base=/user/$(whoami)/global-risk-radar/releases/$(basename "$WORK")/$slug
start=${GRR_ARCHIVE_START:-2024-03-27T00:00:00Z}
end=${GRR_ARCHIVE_END:-2024-03-27T01:00:00Z}
release=${GRR_RELEASE_ID:-gdelt-20240327T0000-0100Z-v1}
read -ra feeds <<< "${GRR_ARCHIVE_FEEDS:-events mentions}"
export PYTHONPATH="$PILOT:${PYTHONPATH:-}"
python3 "$src/archive.py" prepare "$PILOT/masterfilelist.txt.gz" "$ar" "$start" "$end" "$release" --max-bytes "${GRR_MAX_ZIP_BYTES:-16777216}" --feeds "${feeds[@]}"
hdfs dfs -count -q "/user/$(whoami)" >"$ar/quota-before.txt"
read -r _ _ space_limit space_left _ <"$ar/quota-before.txt"
need=$(du -sb "$ar/stage" | cut -f1)
if [[ "$space_left" =~ ^[0-9]+$ ]] && (( space_left < need*12 )); then echo "Insufficient HDFS space"; exit 2; fi
hdfs dfs -mkdir -p "$base"
if ! hdfs dfs -test -e "$base/stage"; then
  temp="$base/upload-$(date +%s%N)"
  hdfs dfs -put "$ar/stage" "$temp"
  hdfs dfs -mv "$temp" "$base/stage"
fi
spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-cores 1 --driver-memory 1g --executor-memory 1g \
 --conf spark.dynamicAllocation.enabled=false --conf spark.sql.shuffle.partitions=2 --conf spark.databricks.delta.snapshotPartitions=2 \
 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
 --jars "$PILOT/deps/delta-spark_2.12-3.3.3.jar,$PILOT/deps/delta-storage-3.3.3.jar" "$src/publish.py" \
 "$base/stage" "$base" "$ar/stage/verified.json" "$ar/ledger.sqlite" "$end"
python3 "$src/archive.py" backup "$ar" "$base" --pilot-script "$PILOT/pilot.py"
hdfs dfs -count -q "/user/$(whoami)" >"$ar/quota-after.txt"
