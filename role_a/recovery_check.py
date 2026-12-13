"""Run the I03 local Delta fault exercise on the 15 checked-in snippets."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3

import deltalake
import pyarrow as pa
import pyarrow.parquet as pq
from fixture import convert

PROJECT=Path(__file__).resolve().parents[1]


def check(ok, name):
    if not ok:
        raise ValueError(name)


def now():
    return datetime.now(timezone.utc).isoformat()


def fingerprint(rows):
    keys={}
    for row in rows:
        digest=hashlib.sha256(row["raw_payload"]).hexdigest()
        check(row["payload_sha256"]==digest,"payload mismatch")
        key=row["record_id"]
        check(key not in keys or keys[key]==digest,"ID conflict")
        keys[key]=digest
    return hashlib.sha256("".join(k+keys[k] for k in sorted(keys)).encode()).hexdigest()


def trial(path, rows, fault):
    path.mkdir()
    ledger=path/"ledger.sqlite"
    target=path/"bronze_records"
    with sqlite3.connect(ledger) as db:
        db.execute("CREATE TABLE run (token INTEGER, expiry INTEGER, version INTEGER)")
        db.execute("INSERT INTO run VALUES (1,10,NULL)")
        db.commit()
        def finish(token,tick):
            return db.execute("UPDATE run SET version=0 WHERE token=? AND expiry>? AND version IS NULL",
                              (token,tick)).rowcount
        check(finish(1,10)==0,"expired owner")
        db.execute("UPDATE run SET token=2,expiry=40 WHERE expiry<=10")
        check(finish(1,11)==0,"stale token")
        db.commit()
        if fault!="before":
            deltalake.write_deltalake(str(target),pa.Table.from_pylist(rows),mode="error")
        if fault!="clean":
            check(db.execute("SELECT version FROM run").fetchone()==(None,),"ledger is ahead")
            check((target/"_delta_log").exists()==(fault=="after"),"wrong interruption point")
    # Reopen both stores after the interruption. Reuse an already committed v0 only after checking it.
    with sqlite3.connect(ledger) as db:
        if not target.exists():
            deltalake.write_deltalake(str(target),pa.Table.from_pylist(rows),mode="error")
        table=deltalake.DeltaTable(str(target))
        actual=table.to_pyarrow_table().to_pylist()
        check(table.version()==0 and len(actual)==len(rows)==15,"unexpected transaction or row count")
        check(len(set(r["record_id"] for r in actual))==15,"duplicate ID")
        check(fingerprint(actual)==fingerprint(rows),"unreconciled content")
        check(Counter(r["feed"] for r in actual)=={"events":5,"mentions":5,"gkg":5},"per-feed count")
        check(finish(2,12)==1 and finish(2,13)==0,"commit guard")
        db.commit()
    return dict(scenario=fault,rows=len(actual),version=table.version(),hash=fingerprint(actual))


def main(out):
    out.mkdir(parents=True)
    start=now()
    convert(PROJECT,out/"fixture.parquet")
    rows=pq.read_table(out/"fixture.parquet").to_pylist()
    outcomes=[trial(out/name,rows,name) for name in ("clean","before","after")]
    check(len({r["hash"] for r in outcomes})==1,"fault outcome")
    check(fingerprint(rows+rows[:5])==fingerprint(rows),"repeated records")
    changed=rows[0]["raw_payload"]+b"changed"
    for name,bad in [("payload mismatch",dict(rows[0],raw_payload=changed)),
                      ("ID conflict",dict(rows[0],raw_payload=changed,payload_sha256=hashlib.sha256(changed).hexdigest()))]:
        try:
            fingerprint(rows+[bad])
        except ValueError as exc:
            check(str(exc)==name,"wrong error")
        else:
            raise RuntimeError("Bad record accepted")
    report=dict(started=start,ended=now(),mode="local fixture",delta_rs=deltalake.__version__,
                pyarrow=pa.__version__,expired_and_stale_token="rejected",conflicts="rejected",
                repeated_input=20,unique=15,outcomes=outcomes)
    (out/"report.json").write_text(json.dumps(report,indent=2)+"\n")
    print("RECOVERY_CHECK_OK",json.dumps(report))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("out",type=Path)
    main(p.parse_args().out)
