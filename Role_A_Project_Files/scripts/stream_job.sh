set -eu
files=$(printf '%s,' stream-deps/*.jar deps/delta*.jar stream_child.py replay-envelopes.jsonl)
spark-submit --master yarn --deploy-mode client --conf spark.dynamicAllocation.enabled=false --conf spark.task.maxFailures=1 --num-executors 1 --executor-cores 1 --executor-memory 1g --conf spark.executor.memoryOverhead=3g --driver-memory 1g --py-files deps/kafka_client.zip --files "${files%,}" stream_harness.py
