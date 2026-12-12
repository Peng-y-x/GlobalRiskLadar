"""Owner's single live publisher. New transport state, same verified Bronze contract."""
from collections import defaultdict
from datetime import datetime, timezone
import fcntl
import getpass
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

from bronze import records, sources, utcnow

CANON = "/user/yp2933_nyu_edu/global-risk-radar/live-core-v1"


def expected(folder, stamp):
    result = []
    for s in sources(folder/(stamp+".txt")):
        digest = hashlib.sha256()
        n = 0
        for r in records(s,folder/"archives"/s["filename"],"verify","verify",""):
            digest.update(bytes.fromhex(r["record_id"])+bytes.fromhex(r["payload_sha256"]))
            n += 1
        result.append(dict(s,rows=n,content_digest=digest.hexdigest()))
    if len(result)!=2 or {s["feed"] for s in result}!={"events","mentions"}:
        raise ValueError("Require a complete pair")
    return result


def write_manifest(fs, JPath, path, data):
    pending = JPath(path+".tmp-"+str(os.getpid()))
    dest = JPath(path)
    writer = fs.create(pending,False)
    try:
        writer.writeBytes(json.dumps(data,sort_keys=True,ensure_ascii=True)+"\n")
        writer.hsync()
    finally:
        writer.close()
    if fs.exists(dest) or not fs.rename(pending,dest):
        raise RuntimeError("Manifest publication conflict")
    source = fs.open(dest)
    try:
        if json.loads(source.readLine())!=data:
            raise ValueError("Manifest readback failed")
    finally:
        source.close()


def publish(spark, work, broker, topics, root):
    from pyspark.sql import functions as F
    from stream import execute
    folder = work/"live"
    target = CANON+"/bronze_records"
    jp = spark._jvm.org.apache.hadoop.fs.Path
    fs = jp(target).getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(jp(target+"/_delta_log")):
        raise RuntimeError("Existing canonical table unavailable")
    slots = sorted(p.stem for p in folder.glob("*.done") if not (work/"published"/p.name).exists())
    pending = {}
    for stamp in slots:
        path = CANON+"/manifests/"+stamp+".json"
        if fs.exists(jp(path)):
            old = fs.open(jp(path))
            try:
                existing = json.loads(old.readLine())
            finally:
                old.close()
            if existing["release_id"]!="live-"+stamp or existing["bronze_path"]!=target:
                raise RuntimeError("Conflicting release")
            prior = {s["file_id"]:s["content_digest"] for s in existing["source_files"]}
            if prior!={s["file_id"]:s["content_digest"] for s in expected(folder,stamp)}:
                raise RuntimeError("Existing release and source disagree")
            (work/"published"/(stamp+".done")).write_text("existing")
        elif len(pending)<36:
            pending["live-"+stamp] = expected(folder,stamp)
    args = SimpleNamespace(root=root,topics=topics,broker=broker,canonical_target=target,
        checkpoint=root+"/checkpoint",starting_offsets="earliest",fail_after_merge=False)
    execute(spark,args)
    version = spark.sql(f"DESCRIBE HISTORY delta.`{target}` LIMIT 1").first().version
    print("LIVE_YARN_COMMIT",spark.sparkContext.applicationId,version,len(pending),flush=True)
    if not pending:
        return
    ids = list(pending)
    data = spark.read.format("delta").option("versionAsOf",version).load(target).where(F.col("release_id").isin(ids))
    check = data.select("release_id","file_id","line_no","record_id","payload_sha256",
                        F.sha2("raw_payload",256).alias("digest")).orderBy("file_id","line_no")
    counts, hashes = defaultdict(int), defaultdict(hashlib.sha256)
    for r in check.toLocalIterator():
        key = (r.release_id,r.file_id)
        counts[key] += 1
        if r.line_no!=counts[key] or r.digest!=r.payload_sha256:
            raise ValueError("Invalid Bronze sequence or hash")
        hashes[key].update(bytes.fromhex(r.record_id)+bytes.fromhex(r.digest))
    audit = spark.read.format("delta").load(root+"/deliveries").where(F.col("release_id").isin(ids))
    grouped = audit.groupBy("release_id","topic","partition").agg(F.min("offset").alias("first"),
        F.max("offset").alias("last"),F.count("*").alias("deliveries"),
        F.countDistinct("offset").alias("distinct_offsets"))
    offsets = defaultdict(list)
    for row in grouped.collect():
        r = row.asDict()
        if r["deliveries"]!=r["distinct_offsets"]:
            raise ValueError("Duplicate delivery offset")
        offsets[r.pop("release_id")].append(r)
    valid = {r.release_id:r.n for r in audit.where("reason is null").groupBy("release_id").agg(
        F.countDistinct("record_id").alias("n")).collect()}
    for rid,files in pending.items():
        total = sum(f["rows"] for f in files)
        if valid.get(rid,0)!=total or sum(v for (k,_),v in counts.items() if k==rid)!=total:
            raise ValueError("Unaccounted records")
        for f in files:
            key = (rid,f["file_id"])
            if counts[key]!=f["rows"] or hashes[key].hexdigest()!=f["content_digest"]:
                raise ValueError("Source digest mismatch")
        receipt = dict(release_id=rid,schema_version="grr.bronze.v1",bronze_path=target,
            delta_version=version,source_files=files,rows=total,offsets=offsets[rid],transport="shared-v2",
            published_utc=utcnow(),application_id=spark.sparkContext.applicationId)
        stamp = rid[5:]
        write_manifest(fs,jp,CANON+"/manifests/"+stamp+".json",receipt)
        (work/"published"/(stamp+".done")).write_text(str(version))
        print("PUBLISHED_V2",stamp,total,version,flush=True)


def supervise():
    os.umask(0o077)
    work = Path.cwd()
    if getpass.getuser()!="yp2933_nyu_edu" or not (work/"initialized").is_file():
        raise RuntimeError("Use the cluster owner directory")
    lock = open(work.parent/"live-core-v1/live.lock","a")
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    (work/"published").mkdir(exist_ok=True)
    failures = 0
    while not Path("STOP_PUBLISH").exists():
        slots = [p for p in Path("live").glob("*.done") if not (work/"published"/p.name).exists()]
        if slots:
            print("SUBMIT",utcnow(),len(slots),flush=True)
            rc = subprocess.call([sys.executable,"-u","shared_yarn.py","--publish"])
            failures = failures+1 if rc else 0
            if failures>=3:
                raise RuntimeError("Inspect publisher before retry")
        time.sleep(90 if failures else 30)


if __name__=="__main__":
    if sys.argv[1:]==["serve"]:
        supervise()
    elif sys.argv[1:2]==["worker"]:
        from pyspark.sql import SparkSession
        session = SparkSession.builder.appName("grr-shared-live-bronze-v2").getOrCreate()
        try:
            publish(session,Path(sys.argv[2]),*sys.argv[3:])
        finally:
            session.stop()
    else:
        raise SystemExit("Use shared_publish.py serve")
