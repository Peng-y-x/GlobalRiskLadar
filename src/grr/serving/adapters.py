"""Read a single D02 release. No publication credentials are required."""
from contextlib import contextmanager
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
import psycopg
from psycopg import sql

from .publication import KEYS, SCHEMA, release_id, verify
from .reader import SnapshotReader

MAX_ROWS = 50000


def metadata(manifest):
    body = {k: v for k, v in manifest.items() if k != "release_id"}
    if manifest["schema"] != SCHEMA or release_id(body) != manifest["release_id"]:
        raise ValueError("Unexpected dashboard release")
    source = manifest["source"]
    if source["mode"] != "fixture" or source["variants"] != ["fixture_core"]:
        raise ValueError("Only the D02 daily fixture contract is supported")
    return dict(source, release=manifest["release_id"], source_id=source["release"],
                models=manifest["models"], code_version=manifest["code_version"])


def ordered(name, rows):
    if len(rows) > MAX_ROWS:
        raise ValueError("Selection exceeds dashboard row limit")
    return sorted(rows, key=lambda r: tuple(r[k] for k in KEYS[name]))


class ParquetReader(SnapshotReader):
    def __init__(self, folder):
        folder = Path(folder)
        manifest, _ = verify(folder)
        self.metadata = metadata(manifest)
        # Pin the verified bytes even if files are later moved or replaced.
        from hashlib import sha256
        self.buffers = {}
        for name, spec in manifest["files"].items():
            raw = (folder / f"{name}.parquet").read_bytes()
            if sha256(raw).hexdigest() != spec["sha256"]:
                raise ValueError("Changed bundle")
            self.buffers[name] = raw

    def _rows(self, name, filters=None):
        table = pq.read_table(pa.BufferReader(self.buffers[name]), filters=filters)
        return ordered(name, table.slice(0, MAX_ROWS + 1).to_pylist())


class PostgresReader(SnapshotReader):
    def __init__(self, conn):
        self.conn = conn
        row = conn.execute("""
            SELECT c.release_id, d.manifest FROM serving.dashboard_current c
            JOIN serving.dashboard_releases d USING(release_id)
            JOIN ops.dataset_releases r USING(release_id)
            WHERE c.singleton AND r.status='validated'
        """).fetchone()
        if not row or row[0] != row[1]["release_id"]:
            raise ValueError("No validated dashboard release")
        self.metadata = metadata(row[1])

    def _rows(self, name, filters=None):
        conditions = [sql.SQL("release_id = %s AND dataset = %s")]
        params = [self.metadata["release"], name]
        for field, op, value in filters or []:
            if field not in KEYS[name] or op not in ("=", ">=", "<="):
                raise ValueError("Unexpected dashboard filter")
            conditions.append(sql.SQL("(payload->>{}) {} %s").format(sql.Literal(field), sql.SQL(op)))
            params.append(value)
        query = sql.SQL("SELECT payload FROM serving.dashboard_rows WHERE {} LIMIT %s").format(
            sql.SQL(" AND ").join(conditions))
        result = self.conn.execute(query, [*params, MAX_ROWS + 1])
        return ordered(name, [r[0] for r in result])


@contextmanager
def database_reader(dsn):
    if not dsn:
        raise ValueError("Missing reader configuration")
    with psycopg.connect(dsn, connect_timeout=3) as conn:
        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute("SET LOCAL statement_timeout = '5s'")
        yield PostgresReader(conn)
