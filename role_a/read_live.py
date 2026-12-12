"""Read one verified live slot, with independent source and payload checks."""
import hashlib
import json
import re
import subprocess
import sys
from collections import defaultdict
from pyspark.sql import SparkSession, functions as F


def verify(spark, path):
    match = re.fullmatch(r"(/user/[a-zA-Z0-9_-]+/global-risk-radar/live-core-v1)/manifests/([0-9]{14})\.json", path)
    if not match:
        raise ValueError("Supply a live HDFS manifest path")
    m = json.loads(subprocess.check_output(["hdfs", "dfs", "-cat", path]))
    if (m["release_id"] != "live-"+match[2] or m["bronze_path"] != match[1]+"/bronze_records"
            or m["schema_version"] != "grr.bronze.v1" or type(m["delta_version"]) is not int):
        raise ValueError("Unexpected release metadata")
    files = {s["file_id"]: s for s in m["source_files"]}
    if len(files) != 2 or {s["feed"] for s in files.values()} != {"events","mentions"}:
        raise ValueError("Source pair missing")
    data = (spark.read.format("delta").option("versionAsOf", m["delta_version"])
            .load(m["bronze_path"]).filter(F.col("release_id")==m["release_id"]))
    rows = data.select("file_id", "feed", "line_no", "record_id", "payload_sha256",
                       F.sha2("raw_payload", 256).alias("digest")).orderBy("file_id","line_no")
    counts, seen = defaultdict(int), set()
    hashes = {fid: hashlib.sha256() for fid in files}
    for row in rows.toLocalIterator():
        fid = row.file_id
        counts[fid] += 1
        if (row.feed != files[fid]["feed"] or row.line_no != counts[fid] or row.record_id in seen
                or row.digest != row.payload_sha256):
            raise ValueError("Invalid feed, line, ID or hash")
        seen.add(row.record_id)
        hashes[fid].update(bytes.fromhex(row.record_id) + bytes.fromhex(row.digest))
    for fid, s in files.items():
        if counts[fid] != s["rows"] or hashes[fid].hexdigest() != s["content_digest"]:
            raise ValueError("Source count or content digest mismatch")
    if len(seen) != m["rows"]:
        raise ValueError("Release row count mismatch")
    print("LIVE_CONSUMER_OK", m["release_id"], "version", m["delta_version"],
          {s["feed"]: counts[fid] for fid,s in files.items()}, spark.sparkContext.applicationId, flush=True)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("grr-live-reader").getOrCreate()
    try:
        if not sys.argv[1:]:
            raise SystemExit("Specify one or more HDFS manifest paths")
        for path in sys.argv[1:]:
            verify(spark, path)
    finally:
        spark.stop()
