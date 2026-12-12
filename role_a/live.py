"""Poll quarter-hour pairs. Drain Kafka with a durable AvailableNow query per pair."""
import fcntl
import getpass
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from bronze import records, sources, utcnow
from live_broker import broker, PREFIX, TOPICS
from producer import instant, parser, run

STEP = timedelta(minutes=15)
FEEDS = {"events", "mentions"}
ROOT = "/user/" + getpass.getuser() + "/global-risk-radar/live-core-v1"
FMT = "%Y%m%d%H%M%S"


def atomic(path, value):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(value)
    tmp.replace(path)


def inventory():
    """Track missing pairs, retry the official inventory at most hourly for old gaps."""
    with urllib.request.urlopen("https://data.gdeltproject.org/gdeltv2/lastupdate.txt", timeout=40) as f:
        latest = f.read(1024 * 1024).decode()
    Path("latest.txt").write_text(latest)
    newest = max(instant(s["available_utc"]) for s in sources("latest.txt") if s["feed"] in FEEDS)
    if newest.minute % 15 or newest.second or newest > datetime.now(timezone.utc) + STEP:
        raise ValueError("Invalid release timestamp")
    start = Path("start.utc")
    if not start.exists():
        atomic(start, (newest - STEP).isoformat())
    first = instant(start.read_text())
    if newest < first:
        raise ValueError("Release clock moved before start")
    pending = []
    while first <= newest:
        stamp = first.strftime(FMT)
        if not Path(stamp + ".done").exists():
            pending.append(stamp)
        first += STEP
    if not pending:
        return []
    now = time.time()
    retry = Path("gaps.json")
    gaps = json.loads(retry.read_text()) if retry.exists() else {}
    wanted = {s for s in pending if not Path(s+".txt").exists()
              and (s == pending[-1] or now >= gaps.get(s, {}).get("retry", 0))}
    lines = latest.splitlines()
    earlier = {s for s in wanted if s < newest.strftime(FMT)}
    if earlier:
        with urllib.request.urlopen("https://data.gdeltproject.org/gdeltv2/masterfilelist.txt", timeout=90) as f:
            lines += [line.decode().strip() for line in f if line.rsplit(b"/", 1)[-1][:14].decode() in earlier]
    for stamp in sorted(wanted):
        pair = sorted(set(line for line in lines if line.rsplit("/", 1)[-1].startswith(stamp+".")
                          and ".gkg." not in line.lower()))
        tmp = Path("candidate.txt")
        tmp.write_text("".join(line+"\n" for line in pair))
        found = sources(tmp) if pair else []
        if len(found) == 2 and {s["feed"] for s in found} == FEEDS:
            tmp.replace(stamp+".txt")
            gaps.pop(stamp, None)
        else:
            gaps[stamp] = dict(found=[s["feed"] for s in found], retry=now+3600)
            print("GAP", stamp, gaps[stamp], flush=True)
    atomic(retry, json.dumps(gaps))
    return [s for s in pending if Path(s+".txt").exists()]


def slot_args(stamp, addr):
    t = datetime.strptime(stamp, FMT).replace(tzinfo=timezone.utc)
    return parser().parse_args(["live", "--manifest", stamp+".txt", "--archives", "archives",
        "--state", "sent.sqlite", "--start", t.isoformat(), "--end", (t+STEP).isoformat(),
        "--broker", addr, "--topic-prefix", PREFIX, "--run-id", PREFIX+"-"+stamp,
        "--release", "live-"+stamp, "--max-rate", "350", "--fetch"])


def publish(stamp, addr):
    from pyspark.sql import SparkSession, functions as F
    from stream import execute
    a = slot_args(stamp, addr)
    a.root, a.checkpoint = ROOT, ROOT+"/checkpoint"
    a.topics, a.starting_offsets, a.fail_after_merge = ",".join(TOPICS), "earliest", False
    spark = SparkSession.builder.appName("grr-live-core-v1").getOrCreate()
    try:
        execute(spark, a)
        target = ROOT+"/bronze_records"
        version = spark.sql(f"DESCRIBE HISTORY delta.`{target}` LIMIT 1").first().version
        rows = spark.read.format("delta").option("versionAsOf", version).load(target)
        rows = rows.where(F.col("release_id") == a.release)
        actual = {}
        for r in rows.select("record_id", "payload_sha256", F.sha2("raw_payload", 256).alias("digest")).collect():
            if r.record_id in actual or r.digest != r.payload_sha256:
                raise ValueError("Duplicate ID or corrupt payload")
            actual[r.record_id] = r.digest
        files = []
        for src in sources(a.manifest):
            count, digest = 0, hashlib.sha256()
            for r in records(src, a.archives/src["filename"], a.run_id, a.release, ""):
                if actual.pop(r["record_id"], None) != r["payload_sha256"]:
                    raise ValueError("Source and committed record differ")
                count += 1
                digest.update(bytes.fromhex(r["record_id"]) + bytes.fromhex(r["payload_sha256"]))
            files.append(dict(src, rows=count, content_digest=digest.hexdigest()))
        if actual:
            raise ValueError("Unexpected committed row")
        audit = spark.read.format("delta").load(ROOT+"/deliveries").where(F.col("release_id")==a.release)
        offsets = [r.asDict() for r in audit.groupBy("topic","partition").agg(
            F.min("offset").alias("first"), F.max("offset").alias("last"),
            F.count("*").alias("deliveries"), F.countDistinct("offset").alias("distinct_offsets")).collect()]
        if any(o["deliveries"] != o["distinct_offsets"] for o in offsets):
            raise ValueError("Duplicate transport offset")
        receipt = dict(release_id=a.release, schema_version="grr.bronze.v1", bronze_path=target,
                       delta_version=version, source_files=files, rows=sum(f["rows"] for f in files),
                       offsets=offsets, published_utc=utcnow(), application_id=spark.sparkContext.applicationId)
        atomic(Path(stamp+".json"), json.dumps(receipt, sort_keys=True)+"\n")
    finally:
        spark.stop()


class PendingSource(Exception):
    """Retry only the affected slot. Never reset the delivery ledger."""


def process(stamp, producer, addr):
    a = slot_args(stamp, addr)
    def send(topic, key, row):
        ack = producer.send(topic, key=key, value=json.dumps(row).encode()).get(timeout=35)
        return ack.partition, ack.offset
    for delay in (15, 60, 180, None):
        result = run(a, send)
        print("SENT", stamp, result, flush=True)
        if not result["failed"] and not result["missing"]:
            break
        if delay is None:
            import sqlite3
            from contextlib import closing
            with closing(sqlite3.connect(a.state)) as db:
                failed_send = db.execute("SELECT 1 FROM failures WHERE run=?", (a.run_id,)).fetchone()
            if not failed_send:
                raise PendingSource(stamp)
        if delay is None or Path("STOP").exists():
            raise RuntimeError("Incomplete source or delivery. Inspect sent.sqlite")
        time.sleep(delay)
    receipt = Path(stamp+".json")
    if not receipt.exists():
        deps = Path(os.environ["GRR_PILOT"])
        jars = [*deps.glob("stream-deps/*.jar"), *deps.glob("deps/delta*.jar")]
        cmd = ["spark-submit", "--master", "local[1]", "--deploy-mode", "client", "--driver-memory", "1g",
               "--conf", "spark.ui.enabled=false", "--conf", "spark.sql.catalogImplementation=in-memory",
               "--conf", "spark.sql.shuffle.partitions=2", "--conf", "spark.databricks.delta.snapshotPartitions=1",
               "--conf", "spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=2",
               "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
               "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
               "--jars", ",".join(map(str,jars)), "--py-files", "bronze.py,stream.py,producer.py,live_broker.py",
               "live.py", "publish", stamp, addr]
        env = dict(os.environ, SPARK_LOCAL_IP="127.0.0.1",
                   GRR_SPARK_KAFKA_CONFIG=str(Path("spark-client.json").resolve()))
        with open("spark.log","w") as log:
            subprocess.run(cmd, env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
    dest = ROOT+"/manifests/"+receipt.name
    if subprocess.run(["hdfs","dfs","-test","-e",dest]).returncode:
        subprocess.run(["hdfs","dfs","-put",str(receipt),dest], check=True)
    if subprocess.check_output(["hdfs","dfs","-cat",dest]) != receipt.read_bytes():
        raise ValueError("Manifest verification failed")
    atomic(Path(stamp+".done"), utcnow())
    print("PUBLISHED", receipt.read_text().strip(), flush=True)


def serve():
    from kafka import KafkaProducer
    os.umask(0o077)
    if Path.cwd().stat().st_mode & 0o077:
        raise RuntimeError("Use a private working directory")
    lock = open("live.lock","w")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if any(Path(".").glob("*.done")):
        if not Path("sent.sqlite").is_file() or not Path("start.utc").exists():
            raise RuntimeError("Producer state missing. Inspect before restarting.")
        for path in ("checkpoint/metadata", "bronze_records/_delta_log", "deliveries/_delta_log"):
            subprocess.run(["hdfs", "dfs", "-test", "-e", ROOT+"/"+path], check=True)
    with broker() as (opts, proc):
        producer = KafkaProducer(**opts, acks="all", retries=2, max_request_size=8*1024*1024)
        try:
            while not Path("STOP").exists():
                if proc.poll() is not None:
                    raise RuntimeError("Broker exited")
                try:
                    slots = inventory()
                    atomic(Path("heartbeat"), utcnow())
                except (OSError, ValueError) as exc:
                    print("DISCOVERY_RETRY", utcnow(), type(exc).__name__, flush=True)
                    time.sleep(60)
                    continue
                # Check for newer releases frequently even during a long catch-up.
                retry_file = Path("source-retry.json")
                retries = json.loads(retry_file.read_text()) if retry_file.exists() else {}
                due = [s for s in slots if time.time() >= retries.get(s, 0)]
                work = due[:3] if len(due) <= 3 else [*due[:2], due[-1]]
                for stamp in work:
                    if Path("STOP").exists():
                        return
                    quota = subprocess.check_output(["hdfs","dfs","-count","-q","/user/"+getpass.getuser()], text=True).split()
                    if int(quota[1]) < 15000 or int(quota[3]) < 55*1024**3 or shutil.disk_usage(".").free < 20*1024**3:
                        raise RuntimeError("Storage reserve reached")
                    try:
                        process(stamp, producer, opts["bootstrap_servers"])
                    except PendingSource:
                        retries[stamp] = time.time()+900
                        print("SOURCE_DEFERRED", stamp, retries[stamp], flush=True)
                    else:
                        retries.pop(stamp, None)
                    atomic(retry_file, json.dumps(retries))
                if len(due) > len(work):
                    continue
                for _ in range(60):
                    if Path("STOP").exists():
                        return
                    time.sleep(1)
        finally:
            producer.close()


if __name__ == "__main__":
    if sys.argv[1:] == ["serve"]:
        serve()
    elif len(sys.argv) == 4 and sys.argv[1] == "publish":
        publish(*sys.argv[2:])
    else:
        raise SystemExit("Run live.py serve")
