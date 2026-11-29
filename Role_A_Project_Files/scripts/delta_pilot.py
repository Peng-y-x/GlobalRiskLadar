import csv, sys
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
base, mode = sys.argv[1:]
spark = SparkSession.builder.appName("risk-radar-delta-"+mode).getOrCreate()
import os
target = base + "/" + os.environ.get("PILOT_DELTA_TABLE","bronze-pilot")
try:
    rows = spark.read.json(base + "/stage/*.jsonl").cache()
    expected = {r['filename']:int(r['rows']) for r in csv.DictReader(open('sample.tsv'),delimiter='\t')}
    for name in sorted(expected):
        (rows.filter(F.col("source_file")==name).write.format("delta").mode("append")
         .option("txnAppId","risk-radar-pilot-"+name).option("txnVersion",0).save(target))
    if mode == 'interrupt':
        print("INJECTED_STOP after Delta writes, before ledger update", flush=True)
        sys.exit(42)
    df = spark.read.format("delta").load(target)
    actual = {r.source_file:r.n for r in df.groupBy('source_file').agg(F.count('*').alias('n')).collect()}
    assert actual == expected, (actual, expected)
    assert df.select('source_file','line_no').distinct().count()==sum(expected.values())
    versions=spark.sql(f"DESCRIBE HISTORY delta.`{target}`").select('version').collect()
    assert sorted(r.version for r in versions)==list(range(len(expected)))
    print(f"DELTA_RECOVERY_OK app={spark.sparkContext.applicationId} files={len(actual)} rows={sum(actual.values())} versions=0..{len(versions)-1}",flush=True)
finally:
    spark.stop()
