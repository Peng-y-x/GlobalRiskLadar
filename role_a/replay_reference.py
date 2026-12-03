"""Freeze the same five-slot real input, expected IDs and envelope as the YARN drill."""
import json
import sys
import zipfile
from pathlib import Path

from bronze import records, sha, sources
from producer import instant
from datetime import timedelta

pilot,out=map(Path,sys.argv[1:])
out.mkdir(exist_ok=True)
frozen=out/"manifest.txt"
rows=(pilot/"backfill-20240325.txt").read_text().splitlines()
frozen.write_text("\n".join(r for r in rows if r.split()[-1].rsplit("/",1)[-1][:14]<"20240325011500")+"\n")
anchor="2026-12-02T00:00:00+00:00"
expected=[]
sample=None
for source in sources(frozen):
    for row in records(source,pilot/"backfill-input"/"20240325"/source["filename"],"example-replay","20240325-first-5",anchor):
        if row["line_no"]>10: break
        expected.append([row["record_id"],row["payload_sha256"]])
        if sample is None:
            sample=dict(row,mode="replay",producer_run_id="example-replay",scheduled_utc=anchor,sent_utc=anchor)
assert len(expected)==100 and len({r[0] for r in expected})==100
definition=dict(data_mode="real records; illustrative send timestamps",manifest_sha256=sha(frozen.read_bytes()),
                order="release slot, file_id, one-based source line",expected_id_hash_pairs=expected)
(out/"expected.json").write_text(json.dumps(definition,indent=2)+"\n")
(out/"example-envelope.json").write_text(json.dumps(sample,indent=2)+"\n")
print("REPLAY_REFERENCE_OK",len(expected),definition["manifest_sha256"],sha((out/"expected.json").read_bytes()))
