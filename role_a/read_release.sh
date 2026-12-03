#!/usr/bin/env bash
set -euo pipefail
src=$(cd "$(dirname "$0")" && pwd)
: "${GRR_DELTA_JARS:?set GRR_DELTA_JARS to the two comma-separated readable Delta JAR paths}"
spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-cores 1 --driver-memory 1g --executor-memory 1g \
 --conf spark.dynamicAllocation.enabled=false --conf spark.sql.shuffle.partitions=2 --conf spark.databricks.delta.snapshotPartitions=2 \
 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
 --jars "$GRR_DELTA_JARS" "$src/read_release.py" "$1"
