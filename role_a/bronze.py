"""GDELT Bronze v1. Input bytes include the original line ending."""
import base64
import csv
import hashlib
import json
import re
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

SCHEMA_VERSION = "grr.bronze.v1"
FEEDS = {"export.csv": "events", "mentions.csv": "mentions", "gkg.csv": "gkg"}


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def identity(*parts):
    return sha(json.dumps(parts, ensure_ascii=False, separators=(",", ":")).encode())


def sources(manifest):
    files = {}
    for line in Path(manifest).read_text().splitlines():
        size, md5, url = line.split()
        parts = urlsplit(url)
        match = re.fullmatch(r"/gdeltv2/(\d{14})\.(export\.CSV|mentions\.CSV|gkg\.csv)\.zip", parts.path, re.I)
        if not match or parts.scheme not in ("http", "https") or parts.netloc != "data.gdeltproject.org" or parts.query or parts.fragment:
            raise ValueError("Invalid GDELT URL: " + url)
        if not re.fullmatch(r"[0-9a-f]{32}", md5.lower()) or int(size) < 1:
            raise ValueError("Invalid source metadata")
        name = parts.path.split("/")[-1]
        canonical = "https://data.gdeltproject.org" + parts.path
        feed = FEEDS[match[2].lower()]
        entry = dict(feed=feed, filename=name, canonical_url=canonical, manifest_md5=md5.lower(),
                     zip_bytes=int(size), file_id=identity(feed, canonical, md5.lower()),
                     available_utc=datetime.strptime(match[1], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc).isoformat())
        if name in files and files[name] != entry:
            raise ValueError("Contradictory manifest entries: " + name)
        files[name] = entry
    if not files:
        raise ValueError("Empty manifest")
    return sorted(files.values(), key=lambda x: (x["available_utc"], x["file_id"]))


def records(source, archive, run_id, release_id, ingested):
    with Path(archive).open("rb") as f:
        if Path(archive).stat().st_size != source["zip_bytes"] or hashlib.file_digest(f, "md5").hexdigest() != source["manifest_md5"]:
            raise ValueError("Archive integrity failure: " + source["filename"])
        f.seek(0)
        with zipfile.ZipFile(f) as z:
            members = z.infolist()
            if len(members) != 1 or members[0].is_dir() or members[0].file_size > 512 * 1024**2:
                raise ValueError("Unexpected archive shape")
            member = members[0].filename
            with z.open(member) as raw:
                for number, line in enumerate(raw, 1):
                    yield dict(schema_version=SCHEMA_VERSION, release_id=release_id, ingest_run_id=run_id,
                               ingested_utc=ingested, feed=source["feed"], file_id=source["file_id"],
                               canonical_url=source["canonical_url"], manifest_md5=source["manifest_md5"],
                               archive_member=member, line_no=number, available_utc=source["available_utc"],
                               record_id=identity(source["file_id"], member, number), payload_sha256=sha(line),
                               raw_b64=base64.b64encode(line).decode("ascii"))


def stage(manifest, archives, counts, out, release, run):
    import pyarrow as pa
    import pyarrow.parquet as pq
    out.mkdir()
    with Path(counts).open() as f:
        expected = {r["filename"]: r for r in csv.DictReader(f, delimiter="\t")}
    source_list = sources(manifest)
    if set(expected) != {s["filename"] for s in source_list}:
        raise ValueError("Verification table and frozen manifest differ")
    timestamp = utcnow()
    (out / "records").mkdir()
    receipts = []
    for src in source_list:
        verify = expected[src["filename"]]
        if src["manifest_md5"] != verify["md5"] or src["zip_bytes"] != int(verify["zip_bytes"]):
            raise ValueError("Independent file receipt disagrees")
        total = raw_bytes = 0
        digest = hashlib.sha256()
        writer = None
        batch = []
        try:
            for rec in records(src, archives / src["filename"], run, release, timestamp):
                payload = base64.b64decode(rec.pop("raw_b64"))
                rec["raw_payload"] = payload
                digest.update(bytes.fromhex(rec["record_id"]) + bytes.fromhex(rec["payload_sha256"]))
                batch.append(rec)
                total += 1
                raw_bytes += len(payload)
                if len(batch) >= 512 or total == int(verify["rows"]):
                    table = pa.Table.from_pylist(batch)
                    if writer is None:
                        writer = pq.ParquetWriter(out / "records" / (src["file_id"] + ".parquet"), table.schema)
                    writer.write_table(table)
                    batch.clear()
        finally:
            if writer:
                writer.close()
        if not total or total != int(verify["rows"]) or raw_bytes != int(verify["raw_bytes"]):
            raise ValueError("Row or byte count mismatch: " + src["filename"])
        receipts.append(dict(**src, archive_member=rec["archive_member"], rows=total, rejected=0,
                             raw_bytes=raw_bytes, content_digest=digest.hexdigest()))
    pq.write_table(pa.Table.from_pylist(receipts), out / "source_files.parquet")
    result = dict(schema_version=SCHEMA_VERSION, release_id=release, ingest_run_id=run, ingested_utc=timestamp,
                  data_mode="real", source_manifest_sha256=sha(Path(manifest).read_bytes()), files=receipts)
    (out / "verified.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser()
    for arg in ("manifest", "archives", "counts", "out"):
        p.add_argument(arg, type=Path)
    p.add_argument("release")
    p.add_argument("run")
    a = p.parse_args()
    stage(**vars(a))
