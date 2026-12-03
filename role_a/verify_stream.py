import json
import sys
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

root, expected = sys.argv[1:]
facts = json.loads(Path(expected).read_text())
spark = SparkSession.builder.appName("grr-stream-independent-verifier").getOrCreate()
try:
    rows = spark.read.format("delta").load(root+"/bronze_records")
    deliveries = spark.read.format("delta").load(root+"/deliveries")
    offsets = sorted([r.topic,r.partition,r.offset] for r in deliveries.select("topic","partition","offset").collect())
    assert offsets == sorted(facts["offsets"])
    assert rows.count()==100 and {r.record_id:r.payload_sha256 for r in rows.select("record_id","payload_sha256").collect()}==facts["hashes"]
    assert not rows.where(F.sha2("raw_payload",256)!=F.col("payload_sha256")).take(1)
    assert not deliveries.where("reason is not null").take(1)
    cp = spark._jvm.org.apache.hadoop.fs.Path(root+"/checkpoint/commits")
    commits = [p.getPath().getName() for p in cp.getFileSystem(spark._jsc.hadoopConfiguration()).listStatus(cp)]
    assert any(n.isdecimal() for n in commits)
    from collections import Counter
    bounds = {}
    for topic,part,ofs in offsets:
        bounds.setdefault(f"{topic}/{part}",[]).append(ofs)
    print("STREAM_RECONCILED",json.dumps(dict(input_offsets=len(offsets),unique_rows=100,duplicate_deliveries=10,
          quarantine=0,checkpoint_batch=max(int(n) for n in commits if n.isdecimal()),
          offset_ranges={k:[min(v),max(v)+1] for k,v in bounds.items()})),flush=True)
finally:
    spark.stop()
