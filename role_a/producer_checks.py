"""Five-slot deterministic acceptance checks. No external service or account required."""
import argparse
import hashlib
import json
import sqlite3
import tempfile
import zipfile
from contextlib import closing
from datetime import datetime,timedelta,timezone
from pathlib import Path

from producer import parser,run,validate


def checks(tmp,manifest,archives,mode):
    start=datetime(2024,3,25,tzinfo=timezone.utc)
    end=start+timedelta(minutes=75)
    def config(name,kind="live"):
        return parser().parse_args([kind,"--manifest",str(manifest),"--archives",str(archives),"--state",str(tmp/"state.sqlite"),
                "--start",start.isoformat(),"--end",end.isoformat(),"--broker","fixture","--topic-prefix","test",
                "--run-id",name,"--release","five-slot-check","--speed","360000","--max-rate","10000","--limit-per-file","10"])
    def collect(a,callback=None):
        result=[]
        def send(topic,key,row):
            if callback: callback(len(result),row)
            result.append((row["record_id"],row["payload_sha256"]))
            return 0,len(result)-1
        return result,run(a,send)
    a=config("ordinary")
    ordinary=[]
    for i in range(1,6):
        a.end=(start+timedelta(minutes=15*i)).isoformat()
        ids,_=collect(a)
        ordinary+=ids
    skipped,summary=collect(config("skipped"))
    assert ordinary==skipped and len(set(skipped))==100 and not summary["missing"]
    full=manifest.read_text()
    missing=config("repair")
    missing.manifest=tmp/"incomplete.txt"
    missing.manifest.write_text("\n".join(r for r in full.splitlines() if "20240325003000.mentions" not in r)+"\n")
    failed=set()
    def fail_once(n,row):
        if n==2 and not failed:
            failed.add(row["record_id"])
            raise IOError("injected")
    part,status=collect(missing,fail_once)
    assert status["missing"]==1 and status["failed"]==1
    missing.manifest.write_text(full)
    repaired,status=collect(missing)
    assert sorted(part+repaired)==sorted(ordinary) and status["failed"]==status["missing"]==0
    with closing(sqlite3.connect(missing.state)) as db:
        assert db.execute("SELECT attempts FROM deliveries WHERE run=? AND id=?",("repair",next(iter(failed)))).fetchone()==(2,)
    seq1,_=collect(config("replay-1","replay"))
    seq2,_=collect(config("replay-2","replay"))
    assert seq1==seq2==ordinary
    interrupted=config("interrupt","replay")
    def interrupt(n,row):
        if n==5: raise KeyboardInterrupt
    try: collect(interrupted,interrupt)
    except KeyboardInterrupt: pass
    else: raise AssertionError("Missing interruption")
    remaining,report=collect(interrupted)
    assert report["skipped"]==5 and remaining==ordinary[5:]
    for speed in [0,-1,float("nan"),float("inf")]:
        bad=config("bad","replay")
        bad.speed=speed
        try: validate(bad)
        except ValueError: pass
        else: raise AssertionError(speed)
    rate=config("rate","replay")
    rate.max_rate=10000
    ticks=[0.]
    def sleep(delta): ticks[0]+=delta
    summary=run(rate,lambda *args:(0,1),lambda:ticks[0],sleep)
    assert ticks[0]>=99/10000-1e-10 and summary["acknowledged"]==100
    return dict(input_mode=mode,slots=5,unique_ids=100,records_in_same_slot=20,ordinary_vs_skipped="equal",
                missing_feeds_repaired=1,failed_sends_retried=1,replay_order_equal=True,interrupted_after=5,
                resumed=95,invalid_speeds_rejected=4,rate_limit_checked=True)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--pilot",type=Path)
    p.add_argument("--output",type=Path)
    a=p.parse_args()
    with tempfile.TemporaryDirectory() as d:
        tmp=Path(d)
        manifest=tmp/"manifest.txt"
        if a.pilot:
            lines=(a.pilot/"backfill-20240325.txt").read_text().splitlines()
            manifest.write_text("\n".join(s for s in lines if s.split()[-1].rsplit("/",1)[-1][:14]<"20240325011500")+"\n")
            archives=a.pilot/"backfill-input"/"20240325"
        else:
            archives=tmp
            lines=[]
            for stamp in ("000000","001500","003000","004500","010000"):
                for feed in ("export.CSV","mentions.CSV"):
                    name=f"20240325{stamp}.{feed}"
                    archive=tmp/(name+".zip")
                    with zipfile.ZipFile(archive,"w") as z:
                        z.writestr(name,b"".join(f"{i}\tfixture\t\n".encode() for i in range(10)))
                    blob=archive.read_bytes()
                    lines.append(f"{len(blob)} {hashlib.md5(blob).hexdigest()} https://data.gdeltproject.org/gdeltv2/{archive.name}")
            manifest.write_text("\n".join(lines)+"\n")
        result=checks(tmp,manifest,archives,"real verified archive subset" if a.pilot else "synthetic")
        if a.output: a.output.write_text(json.dumps(result,indent=2)+"\n")
        print(json.dumps(result))
