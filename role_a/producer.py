"""Bounded live catch-up or timed replay of a frozen GDELT manifest."""
import argparse
import base64
import json
import math
import os
import sqlite3
import time
import urllib.request
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from bronze import records, sha, sources, utcnow


def instant(s):
    t = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("Specify a timezone")
    return t.astimezone(timezone.utc)


def validate(a):
    start, end = instant(a.start), instant(a.end)
    if end <= start or any(t.minute % 15 or t.second or t.microsecond for t in (start, end)):
        raise ValueError("Use a nonempty half-open range aligned to quarter hours")
    if not all(math.isfinite(n) and n > 0 for n in (a.speed, a.max_rate)):
        raise ValueError("Speed and rate must be positive and finite")
    if a.limit_per_file < 0:
        raise ValueError("Negative row limit")
    return start, end


def discover(a):
    """Poll the newest release. Fill intermediate slots from a local or official inventory."""
    import gzip
    from tempfile import NamedTemporaryFile
    lo, hi = validate(a)
    if a.mode != "live":
        raise ValueError("Discovery applies to live mode")
    with urllib.request.urlopen("https://data.gdeltproject.org/gdeltv2/lastupdate.txt",timeout=45) as response:
        latest = response.read(1024*1024).decode().splitlines()
    newest = max(line.split()[-1].rsplit("/",1)[-1][:14] for line in latest)
    a.end = min(hi,datetime.strptime(newest,"%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)+timedelta(minutes=15)).isoformat()
    if instant(a.end)<=lo:
        raise ValueError("No eligible released slots yet")
    first,last = lo.strftime("%Y%m%d%H%M%S"),instant(a.end).strftime("%Y%m%d%H%M%S")
    rows = set()
    def include(lines):
        for line in lines:
            if isinstance(line,bytes): line=line.decode()
            parts=line.split()
            if len(parts)==3 and first<=parts[-1].rsplit("/",1)[-1][:14]<last:
                rows.add(" ".join(parts))
    if first<newest:
        if a.inventory:
            with (gzip.open if a.inventory.suffix==".gz" else open)(a.inventory,"rt") as f: include(f)
        else:
            with urllib.request.urlopen("https://data.gdeltproject.org/gdeltv2/masterfilelist.txt",timeout=90) as f: include(f)
    include(latest)
    with NamedTemporaryFile(mode="w",dir=a.manifest.parent,delete=False) as temp:
        temp.write("".join(line+"\n" for line in sorted(rows)))
    os.replace(temp.name,a.manifest)


def run(a, send, clock=time.monotonic, sleep=time.sleep):
    start, end = validate(a)
    inventory = [] if a.mode=="live" and not a.manifest.stat().st_size else sources(a.manifest)
    entries = {(instant(s["available_utc"]), s["feed"]): s for s in inventory}
    metrics = dict(offered=0, acknowledged=0, skipped=0, missing=0, failed=0)
    tick = clock()
    next_send = tick
    with closing(sqlite3.connect(a.state)) as db, db:
        db.executescript("""
          CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, config TEXT, anchor TEXT, cursor TEXT);
          CREATE TABLE IF NOT EXISTS slots(run TEXT, stamp TEXT, feed TEXT, state TEXT, reason TEXT,
            PRIMARY KEY(run,stamp,feed));
          CREATE TABLE IF NOT EXISTS deliveries(run TEXT, id TEXT, topic TEXT, part INTEGER, ofs INTEGER,
            acknowledged TEXT, attempts INTEGER, PRIMARY KEY(run,id));
          CREATE TABLE IF NOT EXISTS failures(run TEXT,id TEXT,reason TEXT,attempts INTEGER,PRIMARY KEY(run,id));
        """)
        config = json.dumps([a.mode, a.start, a.end if a.mode=="replay" else None, a.speed, a.max_rate,
                             a.topic_prefix, a.release, a.limit_per_file, sorted(a.feeds),
                             sha(a.manifest.read_bytes()) if a.mode=="replay" else None])
        db.execute("INSERT OR IGNORE INTO runs VALUES(?,?,?,NULL)", (a.run_id,config,utcnow()))
        saved, anchor, cursor = db.execute("SELECT config,anchor,cursor FROM runs WHERE id=?", (a.run_id,)).fetchone()
        if config != saved:
            raise ValueError("Run ID already bound to different parameters")
        db.commit()
        slot = instant(cursor) if cursor and a.mode=="live" else start
        while slot < end:
            for feed in sorted(a.feeds, key=lambda f: entries.get((slot,f),{}).get("file_id",f)):
                info = entries.get((slot, feed))
                state, reason = "missing", "absent from manifest"
                if info:
                    state, reason = "verified", None
                    try:
                        archive = a.archives / info["filename"]
                        if not archive.exists() and a.fetch:
                            import tempfile
                            a.archives.mkdir(parents=True, exist_ok=True)
                            with tempfile.NamedTemporaryFile(dir=a.archives, delete=False) as temp:
                                tmp = Path(temp.name)
                            try:
                                urllib.request.urlretrieve(info["canonical_url"], tmp)
                                import hashlib
                                with tmp.open("rb") as f:
                                    if tmp.stat().st_size != info["zip_bytes"] or hashlib.file_digest(f,"md5").hexdigest() != info["manifest_md5"]:
                                        raise ValueError("Downloaded bytes failed verification")
                                os.replace(tmp,archive)
                            finally:
                                tmp.unlink(missing_ok=True)
                        for row in records(info, archive, a.run_id, a.release, anchor):
                            if a.limit_per_file and row["line_no"] > a.limit_per_file:
                                break
                            key = row["record_id"]
                            if db.execute("SELECT 1 FROM deliveries WHERE run=? AND id=?", (a.run_id,key)).fetchone():
                                metrics["skipped"] += 1
                                continue
                            due = instant(anchor) + (slot-start)/a.speed
                            wait = (due - datetime.now(timezone.utc)).total_seconds() if a.mode == "replay" else 0
                            sleep(max(0, wait, next_send-clock()))
                            next_send = clock()+1/a.max_rate
                            payload = base64.b64decode(row["raw_b64"])
                            row.update(mode=a.mode, producer_run_id=a.run_id,
                                       scheduled_utc=due.isoformat() if a.mode=="replay" else None, sent_utc=utcnow())
                            topic = a.topic_prefix + "-" + feed
                            metrics["offered"] += 1
                            prev = db.execute("SELECT attempts FROM failures WHERE run=? AND id=?", (a.run_id,key)).fetchone()
                            attempts = (prev[0] if prev else 0) + 1
                            try:
                                part, offset = send(topic, payload.split(b"\t",1)[0], row)
                            except Exception as exc:
                                db.execute("INSERT OR REPLACE INTO failures VALUES(?,?,?,?)",
                                           (a.run_id,key,type(exc).__name__,attempts))
                                db.commit()
                                raise
                            db.execute("INSERT INTO deliveries VALUES(?,?,?,?,?,?,?)",
                                       (a.run_id,key,topic,part,offset,utcnow(),attempts))
                            db.execute("DELETE FROM failures WHERE run=? AND id=?", (a.run_id,key))
                            metrics["acknowledged"] += 1
                            # Only acknowledged sends enter the transaction. A crash can replay
                            # its uncommitted tail, which Bronze merges by immutable record ID.
                            if metrics["acknowledged"] % getattr(a, "ledger_batch", 1) == 0:
                                db.commit()
                    except Exception as exc:
                        state, reason = "failed", type(exc).__name__ + ": " + str(exc)[:160]
                        metrics["failed"] += 1
                else:
                    metrics["missing"] += 1
                db.execute("INSERT OR REPLACE INTO slots VALUES(?,?,?,?,?)",(a.run_id,slot.isoformat(),feed,state,reason))
                db.commit()
            slot += timedelta(minutes=15)
        gap = db.execute("SELECT min(stamp) FROM slots WHERE run=? AND state!='verified'", (a.run_id,)).fetchone()[0]
        cursor = gap or max(end,instant(cursor) if cursor else start).isoformat()
        db.execute("UPDATE runs SET cursor=? WHERE id=?", (cursor,a.run_id))
    elapsed = max(clock()-tick,1e-9)
    return dict(**metrics, cursor=cursor, elapsed_seconds=elapsed, offered_per_second=metrics["offered"]/elapsed,
                acknowledged_per_second=metrics["acknowledged"]/elapsed, configured_max_rate=a.max_rate)


def parser():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["live","replay"])
    for name in ("manifest","archives","state"):
        p.add_argument("--"+name, type=Path, required=True)
    for name in ("run-id","release","start","end","topic-prefix"):
        p.add_argument("--"+name,required=True)
    p.add_argument("--speed",type=float,default=1)
    p.add_argument("--max-rate",type=float,default=200)
    p.add_argument("--limit-per-file",type=int,default=0)
    p.add_argument("--feeds",nargs="+",choices=["events","mentions","gkg"],default=["events","mentions"])
    p.add_argument("--fetch",action="store_true")
    p.add_argument("--discover",action="store_true",help="Refresh live manifest from GDELT before sending")
    p.add_argument("--inventory",type=Path,help="Frozen masterfilelist for catch-up, optionally gzipped")
    p.add_argument("--broker",required=True)
    return p


if __name__ == "__main__":
    a = parser().parse_args()
    validate(a)
    if a.discover:
        discover(a)
    from kafka import KafkaProducer
    options=json.loads(Path(os.environ["GRR_KAFKA_CLIENT_CONFIG"]).read_text()) if os.environ.get("GRR_KAFKA_CLIENT_CONFIG") else {}
    options.update(bootstrap_servers=a.broker,acks="all",retries=2,max_request_size=8*1024*1024)
    p = KafkaProducer(**options)
    def deliver(topic,key,row):
        ack = p.send(topic,key=key,value=json.dumps(row).encode()).get(timeout=30)
        return ack.partition,ack.offset
    try:
        summary = run(a,deliver)
        p.flush(timeout=30)
        print(json.dumps(summary))
        if summary["failed"] or summary["missing"]:
            raise SystemExit(2)
        marker=a.state.with_name(a.state.name+"."+sha(a.run_id.encode())[:12]+".ready.json")
        marker.write_text(json.dumps(dict(run_id=a.run_id,finished_utc=utcnow(),**summary),indent=2)+"\n")
    finally:
        p.close()
