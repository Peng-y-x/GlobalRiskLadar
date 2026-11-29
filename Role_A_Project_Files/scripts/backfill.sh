set -eu
base="$1"
stop_after="${2:-none}"
for day in 20240325 20240326; do
  manifest_id=$(sha256sum "backfill-$day.txt" | cut -d' ' -f1)
  receipt="receipt-$day-$manifest_id"
  if test -s "$receipt"; then
    echo "SKIP_COMMITTED $day downloaded=0"
    continue
  fi
  python3 backfill_stage.py "$day"
  hdfs dfs -mkdir -p "$base/backfill-input/$day"
  hdfs dfs -put -f "backfill-input/$day/"*.zip "$base/backfill-input/$day/"
  spark-submit --master yarn --deploy-mode client --conf spark.dynamicAllocation.enabled=false --num-executors 2 --executor-cores 1 --driver-memory 2g --executor-memory 2g --conf spark.sql.shuffle.partitions=4 --conf spark.databricks.delta.snapshotPartitions=2 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --jars deps/delta-spark_2.12-3.3.3.jar,deps/delta-storage-3.3.3.jar backfill_spark.py "$base" "$day" "$manifest_id" > "backfill-$day.log" 2>&1
  grep '^BACKFILL_DAY_OK' "backfill-$day.log" > "$receipt.part"
  mv "$receipt.part" "$receipt"
  cat "$receipt"
  if test "$day" = "$stop_after"; then echo "CONTROLLED_STOP $day"; exit 42; fi
done
