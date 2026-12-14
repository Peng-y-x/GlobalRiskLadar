"""D02. A manifest seals a compact collection of Parquet tables and their SQL readback."""
import argparse
from datetime import date, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from psycopg.types.json import Jsonb

KEYS = {
    "assets": ("asset_id",),
    "asset_cells": ("asset_id", "cell_id"),
    "scores": ("variant", "day", "cell_id"),
    "exposure": ("asset_id", "variant", "day"),
    "traffic": ("asset_id", "day"),
    "labels_daily": ("asset_id", "day"),
    "disruptions": ("asset_id", "onset"),
    "alerts": ("asset_id", "variant", "episode_id"),
    "matches": ("asset_id", "variant", "episode_id"),
    "alert_match_states": ("asset_id", "variant", "episode_id"),
    "drivers": ("region_id", "feature_day", "variant"),
}
SCHEMA = "dashboard.v1"


def canonical(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def digest(value):
    return sha256(canonical(value).encode()).hexdigest()


def release_id(body):
    return "d02-" + digest(body)


def checked(rows, meta):
    """Index natural keys and check references before touching the catalog."""
    if set(rows) != set(KEYS):
        raise ValueError("Unexpected set of tables")
    index = {}
    for name, fields in KEYS.items():
        table = index[name] = {}
        for row in rows[name]:
            key = tuple(row[k] for k in fields)
            if not all(key) or key in table:
                raise ValueError(f"Missing or duplicate key in {name}")
            table[key] = row
            if "asset_id" in row and (row["asset_id"],) not in index["assets"]:
                raise ValueError("Unknown asset")
            if "day" in row:
                date.fromisoformat(row["day"])
            if row.get("score") is not None and not 0 <= row["score"] <= 100:
                raise ValueError("Score outside 0–100")
    start, stop = (date.fromisoformat(meta[k]) for k in ("start", "stop"))
    if not 1 <= (stop-start).days <= 366 or not index["assets"] or not meta["variants"]:
        raise ValueError("Invalid evaluation scope")
    for (aid,) in index["assets"]:
        if not any(a == aid for a, _ in index["asset_cells"]):
            raise ValueError("Missing asset geometry")
        for n in range((stop-start).days):
            day = (start + timedelta(days=n)).isoformat()
            if (aid, day) not in index["traffic"] or (aid, day) not in index["labels_daily"]:
                raise ValueError("Missing traffic or label row")
            for variant in meta["variants"]:
                if (aid, variant, day) not in index["exposure"]:
                    raise ValueError("Incomplete exposure window")
    for (aid, variant, day), x in index["exposure"].items():
        for c in x["contributors"]:
            if ((aid, c["cell_id"]) not in index["asset_cells"] or
                    (variant, day, c["cell_id"]) not in index["scores"]):
                raise ValueError("Unknown contributing cell")
    if set(index["alerts"]) != set(index["alert_match_states"]):
        raise ValueError("Missing alert state")
    for (aid, variant, _), alert in index["alerts"].items():
        if (aid, variant, alert["feature_day"]) not in index["exposure"]:
            raise ValueError("Unknown alert exposure")
    for key, match in index["matches"].items():
        if key not in index["alerts"] or (key[0], match["onset"]) not in index["disruptions"]:
            raise ValueError("Orphan match")
    return {name: {canonical(k): v for k, v in table.items()} for name, table in index.items()}


def export(root, code_version):
    from .fixtures import build
    meta, buffers = build()
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root) as temp:
        bundle = Path(temp) / "bundle"
        bundle.mkdir()
        tables = {}
        for name, buffer in buffers.items():
            (bundle / f"{name}.parquet").write_bytes(buffer)
            tables[name] = pq.read_table(pa.BufferReader(buffer)).to_pylist()
        indexed = checked(tables, meta)
        files = {name: dict(rows=len(table), logical=digest(table),
                            sha256=sha256(buffers[name]).hexdigest())
                 for name, table in indexed.items()}
        body = dict(schema=SCHEMA, code_version=code_version, source=meta, files=files,
                    models=sorted({r["model_version"] for t in ("scores", "drivers") for r in tables[t]}))
        manifest = dict(body, release_id=release_id(body))
        (bundle / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        target = root / manifest["release_id"]
        if not target.exists():
            bundle.rename(target)
        verify(target)
        return target


def verify(folder):
    manifest = json.loads((folder / "manifest.json").read_text())
    body = {k: v for k, v in manifest.items() if k != "release_id"}
    if (manifest["schema"] != SCHEMA or manifest["release_id"] != release_id(body)
            or folder.name != manifest["release_id"] or set(manifest["files"]) != set(KEYS)):
        raise ValueError("Invalid release identity or schema")
    tables = {}
    for name, spec in manifest["files"].items():
        raw = (folder / f"{name}.parquet").read_bytes()
        if sha256(raw).hexdigest() != spec["sha256"]:
            raise ValueError(f"Checksum mismatch in {name}")
        tables[name] = pq.read_table(pa.BufferReader(raw)).to_pylist()
    indexed = checked(tables, manifest["source"])
    compare(manifest, indexed)
    return manifest, indexed


def compare(manifest, indexed):
    for name, spec in manifest["files"].items():
        if len(indexed[name]) != spec["rows"] or digest(indexed[name]) != spec["logical"]:
            raise ValueError(f"Record mismatch in {name}")


def readback(conn, manifest):
    indexed = {name: {} for name in KEYS}
    for name, key, payload in conn.execute(
            "SELECT dataset,row_key,payload FROM serving.dashboard_rows WHERE release_id=%s",
            (manifest["release_id"],)):
        indexed[name][key] = payload
    compare(manifest, indexed)


def stage(conn, folder):
    manifest, tables = verify(folder)
    rid = manifest["release_id"]
    with conn.transaction():
        conn.execute("SET LOCAL ROLE grr_migrator")
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (rid,))
        old = conn.execute("""SELECT manifest,status FROM serving.dashboard_releases
            JOIN ops.dataset_releases USING(release_id) WHERE release_id=%s""", (rid,)).fetchone()
        if old:
            if old != (manifest, "validated"):
                raise ValueError("Release conflict")
            readback(conn, manifest)
            return rid
        conn.execute("""INSERT INTO ops.dataset_releases
            (release_id,manifest_uri,schema_version,code_version,status)
            VALUES (%s,%s,%s,%s,'staging')""",
            (rid, (folder / "manifest.json").resolve().as_uri(), SCHEMA, manifest["code_version"]))
        conn.execute("INSERT INTO serving.dashboard_releases VALUES (%s,%s)", (rid, Jsonb(manifest)))
        with conn.cursor().copy("COPY serving.dashboard_rows (release_id,dataset,row_key,payload) FROM STDIN") as copy:
            for name, table in tables.items():
                for key, row in table.items():
                    copy.write_row((rid, name, key, Jsonb(row)))
        readback(conn, manifest)
        conn.execute("UPDATE ops.dataset_releases SET status='validated' WHERE release_id=%s", (rid,))
    return rid


def activate(conn, rid):
    with conn.transaction():
        conn.execute("SET LOCAL ROLE grr_publisher")
        conn.execute("SELECT serving.publish_dashboard(%s)", (rid,))


def main():
    import psycopg
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="action", required=True)
    export_cmd = sub.add_parser("export")
    export_cmd.add_argument("root", type=Path)
    export_cmd.add_argument("--code-version", required=True)
    for action in ("verify", "stage"):
        sub.add_parser(action).add_argument("folder", type=Path)
    sub.add_parser("activate").add_argument("release")
    args = parser.parse_args()
    if args.action == "export":
        print(export(args.root, args.code_version))
    elif args.action == "verify":
        print("VERIFIED", verify(args.folder)[0]["release_id"])
    else:
        with psycopg.connect(os.environ["GRR_DASHBOARD_DSN"], autocommit=True) as conn:
            if args.action == "stage":
                print("VALIDATED", stage(conn, args.folder))
            else:
                activate(conn, args.release)
                print("ACTIVE", args.release)


if __name__ == "__main__":
    main()
