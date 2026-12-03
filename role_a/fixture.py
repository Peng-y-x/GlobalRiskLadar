"""Offline Parquet profile for the three checked-in five-row source fixtures."""
import argparse
import base64
import json
from pathlib import Path

from bronze import SCHEMA_VERSION, identity, sha, sources


def convert(project, output):
    import pyarrow as pa
    import pyarrow.parquet as pq
    pilot=project/"Role_A_Project_Files"
    rows=[]
    for src in sources(pilot/"lastupdate.txt"):
        name=src["filename"][:-4]
        sample=pilot/"B-fixtures"/("first-5-"+name+".tsv")
        for i,raw in enumerate(sample.read_bytes().splitlines(keepends=True),1):
            rows.append(dict(schema_version=SCHEMA_VERSION,release_id="fixture-five-lines-v1",ingest_run_id="offline-fixture",
                             ingested_utc=src["available_utc"],feed=src["feed"],file_id=src["file_id"],
                             canonical_url=src["canonical_url"],manifest_md5=src["manifest_md5"],archive_member=name,
                             available_utc=src["available_utc"],record_id=identity(src["file_id"],name,i),
                             line_no=i,raw_payload=raw,payload_sha256=sha(raw)))
    if len(rows)!=15 or len({r["record_id"] for r in rows})!=15:
        raise ValueError("Versioned fixtures changed")
    output.parent.mkdir(parents=True,exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows),output)
    actual=pq.read_table(output).to_pylist()
    if rows!=actual: raise ValueError("Parquet round-trip failed")
    return dict(data_mode="fixture",rows=15,feeds=3,schema_version=SCHEMA_VERSION,pyarrow=pa.__version__,
                note="Source snippets only. Fixed ingestion timestamp for deterministic local examples.")


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("project",type=Path)
    p.add_argument("output",type=Path)
    a=p.parse_args()
    print(json.dumps(convert(a.project,a.output)))
