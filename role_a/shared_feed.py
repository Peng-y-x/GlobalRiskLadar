"""Owner-only live producer, isolated historical replay and delivery log."""
import argparse
from contextlib import closing
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import time
from kafka import KafkaProducer, KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient
from bronze import utcnow, sources
from producer import parser, run, validate
from live import inventory, slot_args, atomic
from shared_cluster import client, ensure, LIVE, FEEDS, DLQ, ROOT


def producer():
    return KafkaProducer(**client("producer"),acks="all",retries=3,max_in_flight_requests_per_connection=1,
                         max_request_size=8388608,request_timeout_ms=20000)


def deliver(p, topic, key, row):
    if not key:
        raise ValueError("Empty GDELT key")
    meta = p.send(topic,key=key,value=json.dumps(row).encode()).get(timeout=90)
    return [topic,meta.partition,meta.offset]


def dead_letter(p, slot, reason):
    row = dict(schema_version="grr.error.v1",slot=slot,reason=reason,observed=utcnow())
    atomic(Path(slot+".error.json"),json.dumps(row))
    ack = deliver(p,DLQ,slot.encode(),row)
    print("DLQ_ACK",ack,row,flush=True)


def live():
    with closing(producer()) as p:
        root = ROOT/"live"
        root.mkdir(exist_ok=True)
        os.chdir(root)
        lock = open("writer.lock","a")
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if Path("sent.sqlite").exists() and not Path("start.utc").exists():
            raise RuntimeError("Missing original discovery anchor")
        if not Path("start.utc").exists():
            shutil.copyfile(ROOT.parent/"live-core-v1/start.utc","start.utc")
        Path("archives").mkdir(exist_ok=True)
        def send(topic,key,row):
            return deliver(p,topic,key,row)[1:]
        while not Path("STOP").exists():
            if shutil.disk_usage(ROOT).free < 30*1024**3:
                raise RuntimeError("Disk reserve reached")
            try:
                slots = inventory()
                atomic(Path("heartbeat"),utcnow())
            except (OSError,ValueError) as exc:
                print("DISCOVERY_RETRY",type(exc).__name__,flush=True)
                time.sleep(60)
                continue
            for missing in json.loads(Path("gaps.json").read_text() if Path("gaps.json").exists() else "{}"):
                if not Path(missing+".gap-acked").exists():
                    dead_letter(p,missing,"missing_pair_in_inventory")
                    Path(missing+".gap-acked").touch()
            retry = Path("deferred.json")
            deferred = json.loads(retry.read_text()) if retry.exists() else {}
            for stamp in slots:
                if Path("STOP").exists():
                    break
                if deferred.get(stamp,0)>time.time():
                    continue
                a = slot_args(stamp,"internal")
                a.ledger_batch = 64
                a.topic_prefix = LIVE
                a.run_id = LIVE+"-"+stamp
                for src in sources(a.manifest):
                    old = ROOT.parent/"live-core-v1/archives"/src["filename"]
                    dest = Path("archives")/src["filename"]
                    if old.is_file() and not dest.exists():
                        shutil.copyfile(old,dest)
                result = run(a,send)
                p.flush()
                if result["missing"] or result["failed"]:
                    dead_letter(p,stamp,"unresolved_source_or_send")
                    deferred[stamp] = time.time()+900
                else:
                    deferred.pop(stamp,None)
                    atomic(Path(stamp+".done"), json.dumps(dict(result,completed=utcnow())))
                    print("LIVE_ACK",stamp,result["acknowledged"],result["skipped"],flush=True)
                atomic(retry,json.dumps(deferred))
            for _ in range(60):
                if Path("STOP").exists():
                    return
                time.sleep(1)


def replay(c):
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,39}",c.run_id):
        raise ValueError("Use a new lower-case replay ID")
    prefix = "grr-v2-replay-"+c.run_id
    base = ROOT/("run-"+c.run_id)
    a = parser().parse_args(["replay","--start",c.start,"--end",c.end,"--run-id",c.run_id,
        "--topic-prefix",prefix,"--broker","internal","--release","replay-"+c.run_id,
        "--manifest",c.manifest,"--archives",c.archives,"--state",str(base/"sent.sqlite"),
        "--limit-per-file",str(c.limit),"--speed",str(c.speed),"--max-rate",str(c.rate),"--feeds",*c.feeds])
    lo,hi = validate(a)
    if not 1<=a.speed<=1000 or a.max_rate>1000:
        raise ValueError("Outside the course replay budget")
    files = sources(a.manifest)
    from producer import instant
    selected = [s for s in files if lo<=instant(s["available_utc"])<hi and s["feed"] in a.feeds]
    if len(selected)!=int((hi-lo).total_seconds()/900)*len(a.feeds) or any(
        not (a.archives/s["filename"]).is_file() for s in selected):
        raise ValueError("Incomplete input range")
    if c.drill and (len(selected)!=10 or a.limit_per_file!=10 or set(a.feeds)!={"events","mentions"}):
        raise ValueError("Drill expects five pairs with ten rows per file")
    topics = {prefix+"-"+f:FEEDS[f] for f in a.feeds}
    base.mkdir()
    with closing(KafkaAdminClient(**client())) as admin:
        ensure(admin,topics)
    with closing(KafkaConsumer(**client(),group_id=None,enable_auto_commit=False)) as consumer:
        parts = [TopicPartition(t,i) for t,n in topics.items() for i in range(n)]
        # A fresh client needs partition metadata before looking up leader offsets.
        for topic in topics:
            if not consumer.partitions_for_topic(topic):
                raise RuntimeError("Missing topic metadata")
        consumer.assign(parts)
        if any(consumer.end_offsets(parts).values()):
            raise RuntimeError("Nonempty namespace")
    offsets, hashes, first = [], {}, []
    digest = hashlib.sha256()
    with closing(producer()) as p, (base/"trace.jsonl").open("x") as trace:
        def send(topic,key,row,duplicate=False):
            ack = deliver(p,topic,key,row)
            trace.write(json.dumps(dict(ack=ack,record_id=row["record_id"],scheduled=row["scheduled_utc"],
                sent=row["sent_utc"],acknowledged=utcnow(),duplicate=duplicate))+"\n")
            if c.drill:
                hashes[row["record_id"]] = row["payload_sha256"]
                offsets.append(ack)
                if len(first)<10:
                    first.append((topic,key,row))
            if not duplicate:
                digest.update(bytes.fromhex(row["record_id"])+bytes.fromhex(row["payload_sha256"]))
            return ack[1:]
        metrics = run(a,send)
        if metrics["missing"] or metrics["failed"]:
            dead_letter(p,prefix,"incomplete_replay")
            raise RuntimeError(metrics)
        if c.drill:
            if len(hashes)!=100 or len(first)!=10:
                raise RuntimeError("Unexpected drill input")
            for topic,key,row in first:
                send(topic,key,dict(row,sent_utc=utcnow()),True)
            atomic(base/"expected.json",json.dumps(dict(offsets=offsets,hashes=hashes)))
        p.flush()
    summary = dict(run=c.run_id,topics=topics,speed=c.speed,duplicate_deliveries=len(first),
                   order_sha256=digest.hexdigest(),manifest_sha256=hashlib.sha256(a.manifest.read_bytes()).hexdigest(),
                   completed=utcnow(),**metrics)
    atomic(base/"READY.json",json.dumps(summary))
    print("REPLAY_READY",json.dumps(summary),flush=True)


if __name__=="__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser()
    sub = cli.add_subparsers(required=True,dest="mode")
    sub.add_parser("live")
    r = sub.add_parser("replay")
    r.add_argument("run_id")
    r.add_argument("--manifest",default="sample/manifest.txt")
    r.add_argument("--archives",default="sample")
    r.add_argument("--start",default="2024-03-25T00:00:00Z")
    r.add_argument("--end",default="2024-03-25T01:15:00Z")
    r.add_argument("--speed",type=float,default=100)
    r.add_argument("--rate",type=float,default=200)
    r.add_argument("--limit",type=int,default=10)
    r.add_argument("--feeds",choices=list(FEEDS),nargs="+",default=["events","mentions"])
    r.add_argument("--drill",action="store_true")
    args = cli.parse_args()
    live() if args.mode=="live" else replay(args)
