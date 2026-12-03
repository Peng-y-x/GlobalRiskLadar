"""Freeze a bounded GDELT window and independently verify a portable Delta release."""
import argparse
import csv
import gzip
import hashlib
import json
import shutil
import subprocess
import tarfile
import tempfile
import time
from pathlib import Path

from bronze import identity, sha, sources, stage


def prepare(a):
    from pilot import fetch
    from producer import instant
    start, end = instant(a.start), instant(a.end)
    if end<=start or any(t.minute%15 or t.second or t.microsecond for t in (start,end)):
        raise ValueError("Expected nonempty quarter-hour boundaries")
    lo, hi = (t.strftime("%Y%m%d%H%M%S") for t in (start,end))
    a.work.mkdir(exist_ok=True)
    manifest = a.work/"manifest.txt"
    lines = []
    suffix={"events":".export.CSV.zip","mentions":".mentions.CSV.zip","gkg":".gkg.csv.zip"}
    with gzip.open(a.inventory,"rt") as f:
        for line in f:
            name=line.split()[-1].rsplit("/",1)[-1]
            if lo<=name[:14]<hi and name.endswith(tuple(suffix[k] for k in a.feeds)):
                lines.append(line.strip())
    frozen="\n".join(sorted(lines))+"\n"
    if manifest.exists() and manifest.read_text()!=frozen:
        raise ValueError("Archive inventory changed since freeze")
    manifest.write_text(frozen)
    files = sources(manifest)
    compressed=sum(r["zip_bytes"] for r in files)
    if compressed>a.max_bytes or compressed*24>shutil.disk_usage(a.work).free:
        raise ValueError("Workload exceeds archive byte budget or transient disk allowance")
    receipts = []
    start_time=time.monotonic()
    for line in sorted(lines):
        receipts.append(fetch(line,a.work/"input"))
    counts=a.work/"counts.tsv"
    with counts.open("w",newline="") as f:
        w=csv.writer(f,delimiter="\t",lineterminator="\n")
        w.writerow(["filename","zip_bytes","md5","raw_bytes","rows","download_verify_seconds"])
        w.writerows(receipts)
    if not (a.work/"stage"/"verified.json").is_file():
        with tempfile.TemporaryDirectory(dir=a.work) as tmp:
            stage(manifest,a.work/"input",counts,Path(tmp)/"data",a.release,a.work.name)
            (Path(tmp)/"data").rename(a.work/"stage")
    metrics = dict(start=a.start,end_exclusive=a.end,expected_slots_per_feed=int((end-start).total_seconds()/900),
                   files_by_feed={feed:sum(f["feed"]==feed for f in files) for feed in a.feeds},
                   compressed_bytes=compressed,raw_bytes=sum(r[3] for r in receipts),rows=sum(r[4] for r in receipts),
                   staged_parquet_bytes=sum(p.stat().st_size for p in (a.work/"stage").rglob("*.parquet")),
                   stage_seconds=round(time.monotonic()-start_time,3),silver_bytes=None,limit_bytes=a.max_bytes)
    (a.work/"coverage.json").write_text(json.dumps(metrics,indent=2)+"\n")
    print("ARCHIVE_STAGED",json.dumps(metrics),flush=True)


def backup(a):
    import pyarrow.parquet as pq
    with tempfile.TemporaryDirectory(dir=a.work) as tmp:
        root=Path(tmp)
        export=root/"bundle"
        export.mkdir()
        for name in ("bronze_records","release.json"):
            subprocess.run(["hdfs","dfs","-get",a.release_root+"/"+name,str(export/name)],check=True)
        for name in ("coverage.json","counts.tsv","manifest.txt"):
            shutil.copyfile(a.work/name,export/name)
        shutil.copyfile(a.work/"stage"/"source_files.parquet",export/"source_files.parquet")
        shutil.copyfile(a.work/"stage"/"verified.json",export/"verified.json")
        code_dir=export/"code"
        code_dir.mkdir()
        for path in Path(__file__).parent.glob("*.py"):
            shutil.copyfile(path,code_dir/path.name)
        for name in ("run_archive.sh","run_bronze.sh"):
            shutil.copyfile(Path(__file__).with_name(name),code_dir/name)
        if a.pilot_script:
            shutil.copyfile(a.pilot_script,code_dir/"pilot.py")
        hashes={str(p.relative_to(export)):sha(p.read_bytes()) for p in sorted(export.rglob("*")) if p.is_file()}
        (export/"checksums.json").write_text(json.dumps(hashes,indent=2))
        bundle=root/"release.tar.gz"
        with tarfile.open(bundle,"w:gz",compresslevel=2) as t: t.add(export,arcname="bundle")
        restore=root/"reopened"
        with tarfile.open(bundle) as t: t.extractall(restore,filter="data")
        restored=restore/"bundle"
        for name,digest in hashes.items():
            if sha((restored/name).read_bytes())!=digest: raise ValueError("Backup differs: "+name)
        meta=json.loads((restored/"release.json").read_text())
        table=restored/"bronze_records"
        active=set()
        for v in range(meta["delta_version"]+1):
            for line in (table/"_delta_log"/f"{v:020}.json").read_text().splitlines():
                action=json.loads(line)
                if "remove" in action: active.discard(action["remove"]["path"])
                if "add" in action: active.add(action["add"]["path"])
        observed={}
        for file in active:
            for batch in pq.ParquetFile(table/file).iter_batches(batch_size=1024):
                for row in batch.to_pylist():
                    if sha(row["raw_payload"])!=row["payload_sha256"] or row["record_id"]!=identity(row["file_id"],row["archive_member"],row["line_no"]):
                        raise ValueError("Restored row identity/hash mismatch")
                    current=observed.setdefault(row["file_id"],{})
                    if row["line_no"] in current: raise ValueError("Duplicate restored record")
                    current[row["line_no"]]=bytes.fromhex(row["record_id"])+bytes.fromhex(row["payload_sha256"])
        if set(observed)!={f["file_id"] for f in meta["files"]}: raise ValueError("Restored file set mismatch")
        for f in meta["files"]:
            rows=observed[f["file_id"]]
            digest=hashlib.sha256()
            for i in range(1,f["rows"]+1): digest.update(rows[i])
            if len(rows)!=f["rows"] or digest.hexdigest()!=f["content_digest"]: raise ValueError("Restored file differs")
        result=dict(files=len(observed),rows=sum(map(len,observed.values())),archive_bytes=bundle.stat().st_size,
                    sha256=sha(bundle.read_bytes()),delta_version=meta["delta_version"],verified_members=len(hashes),
                    delta_data_bytes=sum((table/p).stat().st_size for p in active))
        shutil.copyfile(bundle,a.work/"verified-release.tar.gz")
        (a.work/"backup.json").write_text(json.dumps(result,indent=2)+"\n")
        print("ARCHIVE_BACKUP_OK",json.dumps(result),flush=True)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    sub=p.add_subparsers(dest="action",required=True)
    prep=sub.add_parser("prepare")
    prep.add_argument("inventory",type=Path)
    prep.add_argument("work",type=Path)
    for k in ("start","end","release"): prep.add_argument(k)
    prep.add_argument("--max-bytes",type=int,required=True)
    prep.add_argument("--feeds",nargs="+",choices=["events","mentions","gkg"],default=["events","mentions"])
    b=sub.add_parser("backup")
    b.add_argument("work",type=Path)
    b.add_argument("release_root")
    b.add_argument("--pilot-script",type=Path)
    a=p.parse_args()
    (prepare if a.action=="prepare" else backup)(a)
