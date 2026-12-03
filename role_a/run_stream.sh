#!/usr/bin/env bash
# Consume currently available messages from an authorized team endpoint.
set -euo pipefail
src=$(cd "$(dirname "$0")" && pwd)
: "${GRR_DATA_ROOT:?}" "${GRR_CHECKPOINT_ROOT:?}" "${GRR_KAFKA_BOOTSTRAP:?}" "${GRR_DELTA_JARS:?}" "${GRR_SPARK_KAFKA_JARS:?}"
scenario=${1:?supply live or replay plus a unique run name}
topics=${2:?supply comma-separated topics}
[[ "$scenario" =~ ^(live|replay)-[a-zA-Z0-9_-]+$ ]]
spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-cores 1 --driver-memory 1g --executor-memory 1g \
 --conf spark.dynamicAllocation.enabled=false --conf spark.sql.shuffle.partitions=2 --conf spark.databricks.delta.snapshotPartitions=2 \
 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
 --jars "$GRR_DELTA_JARS,$GRR_SPARK_KAFKA_JARS" --py-files "$src/bronze.py" "$src/stream.py" \
 --broker "$GRR_KAFKA_BOOTSTRAP" --topics "$topics" --root "$GRR_DATA_ROOT/$scenario/v1" --checkpoint "$GRR_CHECKPOINT_ROOT/$scenario/v1" "${@:3}"
