"""Publish one frozen release. Invoke through run_bronze.sh on the course master."""
import argparse
import fcntl
import json
import os
import sqlite3
import subprocess
import uuid
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def hdfs(*args, **kwargs):
    return subprocess.run(["hdfs", "dfs", *args], check=True, **kwargs)


def commit(spark, args, meta, db):
    target = args.root + "/bronze_records"
    src = spark.read.parquet(args.stage + "/records")
    total = sum(f["rows"] for f in meta["files"])
    if src.count() != total or src.select("record_id").distinct().count() != total:
        raise ValueError("Staged identity/count mismatch")
    if src.where(F.sha2("raw_payload", 256) != F.col("payload_sha256")).take(1):
        raise ValueError("Staged payload hash mismatch")
    token = uuid.uuid4().hex
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS files(file_id TEXT PRIMARY KEY, stage TEXT, expected INTEGER, rejected INTEGER, token TEXT, version INTEGER)")
        for f in meta["files"]:
            db.execute("INSERT INTO files VALUES(?,?,?,?,?,NULL) ON CONFLICT(file_id) DO UPDATE SET token=excluded.token",
                       (f["file_id"], args.stage, f["rows"], f["rejected"], token))
    if args.fault == "before":
        raise RuntimeError("INJECTED_BEFORE_DELTA")
    path = spark._jvm.org.apache.hadoop.fs.Path(target + "/_delta_log")
    if not path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path):
        src.coalesce(2).write.format("delta").mode("errorifexists").save(target)
    # A release namespace is immutable. An existing transaction must exactly match its frozen input.
    version = spark.sql(f"DESCRIBE HISTORY delta.`{target}` LIMIT 1").first().version
    if args.fault == "after":
        raise RuntimeError("INJECTED_AFTER_DELTA")
    actual = spark.read.format("delta").option("versionAsOf", version).load(target).select(*src.columns)
    if src.exceptAll(actual).take(1) or actual.exceptAll(src).take(1):
        raise ValueError("Frozen release differs from staged input")
    counter = {r.file_id: r["count"] for r in actual.groupBy("file_id").count().collect()}
    if counter != {f["file_id"]: f["rows"] for f in meta["files"]}:
        raise ValueError("Per-file reconciliation failed")
    with db:
        changed = db.execute("UPDATE files SET version=? WHERE token=?", (version, token)).rowcount
        if changed != len(counter):
            raise RuntimeError("Stale ledger fence")
    result = dict(meta, bronze_path=target, delta_version=version, source_files_path=args.stage+"/source_files.parquet",
                  staged_uri=args.stage, rows_expected=total, rows_accepted=total, rows_rejected=0, raw_payload_count=total,
                  file_count=len(counter), application_id=spark.sparkContext.applicationId,
                  schema=actual.schema.jsonValue(), input_cutoff_exclusive=args.cutoff)
    path = args.root + "/release.json"
    try:
        existing = hdfs("-cat", path, capture_output=True, text=True)
    except subprocess.CalledProcessError as exc:
        if "No such file" not in exc.stderr and "does not exist" not in exc.stderr:
            raise
    else:
        prior = json.loads(existing.stdout)
        if {k:v for k,v in prior.items() if k != "application_id"} != {k:v for k,v in result.items() if k != "application_id"}:
            raise ValueError("Conflicting release manifest")
        return prior
    local = Path(args.ledger).with_suffix(".release.json")
    local.write_text(json.dumps(result, indent=2)+"\n")
    temp = path + "." + token
    hdfs("-put", str(local), temp)
    hdfs("-mv", temp, path)
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    for arg in ("stage", "root", "verified", "ledger", "cutoff"):
        p.add_argument(arg)
    p.add_argument("--fault", choices=["before", "after"])
    a = p.parse_args()
    with open(a.ledger+".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        meta = json.loads(Path(a.verified).read_text())
        spark = SparkSession.builder.appName("grr-bronze-release").getOrCreate()
        try:
            with sqlite3.connect(a.ledger) as db:
                result = commit(spark, a, meta, db)
            print("BRONZE_OK", result["bronze_path"], result["delta_version"], result["rows_accepted"], flush=True)
        finally:
            spark.stop()
