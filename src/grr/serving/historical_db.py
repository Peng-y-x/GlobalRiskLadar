"""PostgreSQL publication and readback for the frozen regional and asset exports."""
from hashlib import sha256
import json
import psycopg
from .historical_sample import load_sample
from .validation_handoff import load_handoff


def encode(row):
    return json.dumps(row, sort_keys=True, separators=(",", ":"), allow_nan=False,
                      default=lambda value: value.isoformat())


def records(scores, assets):
    for (variant, kind), rows in scores.items():
        for row in rows:
            yield "scores", "/".join((variant, kind, row["region_id"])), encode(row)
    for name in ("assets", "exposure", "traffic", "labels"):
        for key, row in assets[name].items():
            yield name, encode(key), encode(row)
    for i, row in enumerate(assets["disruptions"]):
        yield "disruptions", str(i), encode(row)
    yield "summary", "core", encode(assets["summary"])
    yield "manifest", "core", encode(assets["manifest_sha"])


def fingerprint(rows):
    digest = sha256(b"grr-retrospective-v1\n")
    for row in rows:
        digest.update(encode(row).encode() + b"\n")
    return digest.hexdigest()


def fetch(conn, release):
    rows = conn.execute("""SELECT dataset, item, body FROM retrospective.observations
        WHERE release = %s ORDER BY dataset COLLATE "C", item COLLATE "C" """, (release,)).fetchall()
    if not rows or fingerprint(rows) != release:
        raise ValueError("Incomplete or altered PostgreSQL snapshot")
    return rows


def publish(conn, scores_path, assets_path):
    rows = sorted(records(load_sample(scores_path), load_handoff(assets_path)))
    release = fingerprint(rows)
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('grr-retrospective'))")
        if not conn.execute("SELECT 1 FROM retrospective.observations WHERE release=%s LIMIT 1",
                            (release,)).fetchone():
            with conn.cursor().copy("COPY retrospective.observations FROM STDIN") as copy:
                for row in rows:
                    copy.write_row((release, *row))
        fetch(conn, release)
        conn.execute("""INSERT INTO retrospective.current_snapshot VALUES (true,%s,clock_timestamp())
            ON CONFLICT (singleton) DO UPDATE SET release=excluded.release, published=excluded.published
            WHERE retrospective.current_snapshot.release <> excluded.release""", (release,))
    return release, len(rows)


def connect(dsn):
    if not dsn:
        raise ValueError("Missing reader connection")
    return psycopg.connect(dsn, connect_timeout=3,
                           options="-c default_transaction_read_only=on -c statement_timeout=12000")


def current(dsn):
    with connect(dsn) as conn:
        row = conn.execute("SELECT release,published FROM retrospective.current_snapshot WHERE singleton").fetchone()
        if not row:
            raise ValueError("No historical release")
        return row


def read(dsn, release):
    with connect(dsn) as conn:
        rows = fetch(conn, release)
    scores = {}
    data = dict(assets={}, exposure={}, traffic={}, labels={}, disruptions=[])
    for name, key, body in rows:
        row = json.loads(body)
        if name == "scores":
            scores.setdefault((row["variant"], row["region_kind"]), []).append(row)
        elif name == "manifest":
            data["manifest_sha"] = row
        elif name == "summary":
            data["summary"] = row
        elif name == "disruptions":
            data[name].append(row)
        elif name == "assets":
            data[name][row["asset_id"]] = row
        else:
            data[name][row["asset_id"], row["day"]] = row
    data["disruptions"].sort(key=lambda row: row["onset"])
    return scores, data
