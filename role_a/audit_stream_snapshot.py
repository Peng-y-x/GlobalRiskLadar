"""Read a downloaded proof without Spark or a running broker; use for the 110-delivery drill."""
import argparse
import base64
from collections import Counter
import json
from pathlib import Path

import pyarrow.parquet as pq
from bronze import sha


def rows(folder):
    active=set()
    for log in sorted((folder/"_delta_log").glob("[0-9]*.json")):
        for line in log.read_text().splitlines():
            action=json.loads(line)
            if "remove" in action: active.discard(action["remove"]["path"])
            if "add" in action: active.add(action["add"]["path"])
    for f in sorted(active): yield from pq.read_table(folder/f).to_pylist()


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("root",type=Path)
    p.add_argument("reference",type=Path)
    p.add_argument("output",type=Path)
    a=p.parse_args()
    expected=json.loads((a.reference/"expected.json").read_text())["expected_id_hash_pairs"]
    gold=dict(expected)
    counts=Counter(r[0] for r in expected+expected[:10])
    canonical=list(rows(a.root/"bronze_records"))
    assert len(canonical)==100 and {r["record_id"]:sha(r["raw_payload"]) for r in canonical}==gold
    audit=list(rows(a.root/"deliveries"))
    assert len(audit)==110 and Counter(r["record_id"] for r in audit)==counts
    bounds={}
    for row in audit:
        assert row["reason"] is None and sha(row["raw_payload"])==gold[row["record_id"]]
        assert base64.b64decode(json.loads(row["value"])["raw_b64"],validate=True)==row["raw_payload"]
        bounds.setdefault(row["topic"],[]).append(row["offset"])
        assert row["partition"]==0
    log=(a.root/"checkpoint"/"offsets"/"0").read_text().splitlines()
    end=json.loads(log[-1])
    for topic,offsets in bounds.items():
        assert sorted(offsets)==list(range(end[topic]["0"]))
    assert (a.root/"checkpoint"/"commits"/"0").exists()
    result=dict(offsets=len(audit),unique_rows=len(canonical),duplicate_deliveries=10,quarantine=0,
                committed_batch=0,end_offsets_exclusive=end,source_hashes_match=True)
    a.output.write_text(json.dumps(result,indent=2)+"\n")
    print("PORTABLE_STREAM_OK",json.dumps(result))
