import sys
from pyspark.sql import SparkSession
source, target = sys.argv[1:]
spark = SparkSession.builder.appName("global-risk-radar-p05").getOrCreate()
try:
    rows = spark.read.text(source)
    before = rows.count()
    if before != 3:
        raise ValueError(f"Expected 3 feed entries, got {before}")
    rows.write.parquet(target)
    after = spark.read.parquet(target).count()
    assert before == after
    print(f"P05_OK app={spark.sparkContext.applicationId} rows={after}", flush=True)
finally:
    spark.stop()
