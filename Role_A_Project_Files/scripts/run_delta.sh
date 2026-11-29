set -eu
base="$1"
mode="$2"
spark-submit --master yarn --deploy-mode client --conf spark.dynamicAllocation.enabled=false --num-executors 1 --executor-cores 1 --driver-memory 1g --executor-memory 1g --conf spark.sql.shuffle.partitions=2 --conf spark.databricks.delta.snapshotPartitions=2 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --jars deps/delta-spark_2.12-3.3.3.jar,deps/delta-storage-3.3.3.jar delta_pilot.py "$base" "$mode"
