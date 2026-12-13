"""Export the frozen Bronze v0 release from HDFS and reopen every copied part."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import time

import pyarrow.parquet as pq

RUN = "formal-2024-22yH5g"
SOURCE = "/user/yp2933_nyu_edu/global-risk-radar/formal/"+RUN
PINS = {"pipeline-v3.tgz":"ab4b487dab3be98315bbae3d7bf4e288acd37265824b06bd6c52f7a6b0f4bd58",
        "frozen.tgz":"209676fc8370ee6822907d8252685164e9d5d1fd7dfdc85ff3c1293d01a6eaf0",
        "closeout/releases.csv":"3d1e8f38966abfff8c7826be0ad226da004a308fb1d3f9677a1f861738e7f680",
        "closeout/summary.json":"707ea58a8c1b9e4fc671018aa38fdaaad28444de8e74fab1d91ea223c6a40703"}


def utc():
    return datetime.now(timezone.utc).isoformat()


def check(ok, why):
    if not ok:
        raise ValueError(why)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()


def atomic(path, data):
    tmp = path.with_suffix(path.suffix+".pending")
    tmp.write_text(json.dumps(data,sort_keys=True)+"\n")
    tmp.replace(path)


def export(root, source, jobs, verify):
    if not verify:
        import pyarrow.fs as fs
        h = fs.HadoopFileSystem("default",0)
        check((source/"PAUSE").is_file() and source.name==RUN,"Use the closed release")
        check(root.resolve()!=source.resolve() and source.resolve() not in root.resolve().parents,"Separate storage required")
        if not (root/"metadata.json").exists():
            check(shutil.disk_usage(root).free>215*2**30,"Insufficient free disk")
            for name in ["pipeline-v3.tgz","frozen.tgz","closeout"]:
                p = source/name
                if p.is_dir():
                    shutil.copytree(p,root/name,dirs_exist_ok=True)
                else:
                    shutil.copyfile(p,root/name)
            atomic(root/"metadata.json",dict(run=RUN,source=SOURCE,started=utc(),pins=PINS))
    for name,sha in PINS.items():
        check(digest(root/name)==sha,name)
    for line in (root/"closeout/SHA256SUMS").read_text().splitlines():
        sha,name = line.split()
        check(digest(root/"closeout"/name)==sha,name)
    with (root/"closeout/releases.csv").open() as f:
        index = list(csv.DictReader(f))
    check(len(index)==len({r["release_json"] for r in index})==1189,"Release index")
    def day(row):
        rel = row["kind"]+"/"+row["date_utc"]
        dest = root/rel
        check(row["release_json"]==SOURCE+"/"+rel+"/release.json" and row["delta_version"]=="0",rel)
        receipt = dest/"snapshot.json"
        if verify or receipt.exists():
            meta = json.loads(receipt.read_bytes())
            check(meta["release"]==rel,rel)
            for name,sha in meta["hashes"].items():
                check(digest(dest/name)==sha,rel+"/"+name)
        else:
            check(shutil.disk_usage(root).free>40*2**30,"Disk reserve")
            path = SOURCE+"/"+rel
            files = h.get_file_info(fs.FileSelector(path,recursive=True))
            meta = dict(release=rel,hashes={})
            for item in files:
                if item.type!=fs.FileType.File:
                    continue
                name = item.path[len(path)+1:]
                check(name and not Path(name).is_absolute() and ".." not in Path(name).parts,name)
                out = dest/name
                out.parent.mkdir(parents=True,exist_ok=True)
                tmp = out.with_suffix(out.suffix+".pending")
                for attempt in range(4):
                    try:
                        stream_hash = hashlib.sha256()
                        with h.open_input_stream(item.path) as f, tmp.open("wb") as g:
                            while data:=f.read(1024*1024):
                                stream_hash.update(data)
                                g.write(data)
                            g.flush()
                            os.fsync(g.fileno())
                        check(tmp.stat().st_size==item.size and digest(tmp)==stream_hash.hexdigest(),name)
                        tmp.replace(out)
                        meta["hashes"][name] = stream_hash.hexdigest()
                        break
                    except OSError:
                        if attempt==3:
                            raise
                        time.sleep(2**attempt)
        reljson = json.loads((dest/"release.json").read_bytes())
        raw = json.loads((dest/"receipt.json").read_bytes())
        n = int(row["rows"])
        check(reljson["rows_accepted"]==reljson["raw_payload_count"]==raw["rows"]==n and
              reljson["rows_rejected"]==reljson["delta_version"]==0,rel)
        check(reljson["ingest_run_id"]==RUN and reljson["bronze_path"]==SOURCE+"/"+rel+"/bronze_records",rel)
        zips = int(row["zip_count"])
        check(pq.read_metadata(dest/"source_files.parquet").num_rows==zips==len(reljson["files"]),rel)
        check({x["file_id"]:x["rows"] for x in raw["files"]}==
              {x["file_id"]:x["rows"] for x in reljson["files"]},rel)
        table = dest/"bronze_records"
        actions = [json.loads(line) for line in (table/"_delta_log/00000000000000000000.json").read_bytes().splitlines()]
        parts = {x["add"]["path"]:x["add"]["size"] for x in actions if "add" in x}
        check(len(parts)==int(row["parquet_parts"]) and sum(parts.values())==int(row["parquet_bytes"]),rel)
        check(parts=={p.name:p.stat().st_size for p in table.glob("*.parquet")},rel)
        check(sum(pq.read_metadata(table/f).num_rows for f in parts)==n,rel)
        check(all("bronze_records/"+p in meta["hashes"] for p in parts),rel)
        if not receipt.exists():
            atomic(receipt,meta)
        return [rel,digest(receipt),n,zips,len(parts),sum(parts.values()),len(meta["hashes"])]
    results=[]
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        for result in pool.map(day,index):
            results.append(result)
            if len(results) in (1,10) or len(results)%50==0:
                print(utc(),"REOPENED",len(results),result[0],sum(x[5] for x in results),flush=True)
    totals=[sum(r[i] for r in results) for i in range(2,7)]
    check(totals[:4]==[452939604,201743,9116,179426353662],"Totals "+str(totals))
    hashes="".join(d+"  "+k+"/snapshot.json\n" for k,d,*_ in results)
    seal=hashlib.sha256(hashes.encode()).hexdigest()
    if verify:
        check((root/"receipts.sha256").read_text()==hashes and json.loads((root/"verified.json").read_text())["seal"]==seal,"Snapshot seal")
    else:
        (root/"receipts.sha256").write_text(hashes)
        atomic(root/"verified.json",dict(utc=utc(),run=RUN,releases=len(results),rows=totals[0],zips=totals[1],
            parts=totals[2],parquet_bytes=totals[3],copied_files=totals[4],seal=seal))
    print(utc(),"SNAPSHOT_OK",len(results),totals,seal,flush=True)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("destination",type=Path)
    p.add_argument("--source",type=Path,help="Stopped producer directory. Omit for offline verification.")
    p.add_argument("--jobs",type=int,choices=range(1,7),default=4)
    args=p.parse_args()
    os.umask(0o077)
    if args.source:
        args.destination.mkdir(exist_ok=True)
    with (args.destination/".lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        export(args.destination,args.source,args.jobs,not args.source)
