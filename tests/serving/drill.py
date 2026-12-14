"""Create a private disposable database only. No shared DSN or existing database accepted."""
import argparse
from contextlib import contextmanager
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

import psycopg

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from grr.serving import publication as pub


def docker(*args, password=None):
    import os
    env = os.environ.copy()
    if password:
        env["POSTGRES_PASSWORD"] = password
    return subprocess.check_output(["docker", *args], text=True, env=env).strip()


@contextmanager
def database():
    password = secrets.token_hex(24)
    cid = docker("run", "--rm", "-d", "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=grr",
                 "-p", "127.0.0.1::5432", "postgres:16", password=password)
    try:
        port = int(docker("port", cid, "5432/tcp").split(":")[-1])
        def connect():
            return psycopg.connect(host="127.0.0.1", hostaddr="127.0.0.1", port=port,
                                   user="postgres", password=password, dbname="grr",
                                   autocommit=True, connect_timeout=3)
        for attempt in range(60):
            try:
                with connect() as db:
                    print("POSTGRES", db.execute("SHOW server_version").fetchone()[0])
                break
            except psycopg.OperationalError:
                if attempt == 59:
                    raise
                time.sleep(.5)
        yield connect
    finally:
        docker("stop", "--timeout", "5", cid)


def current(conn):
    return conn.execute("SELECT release_id FROM serving.dashboard_current").fetchone()[0]


def expect(error, fn, *args):
    try:
        fn(*args)
    except error:
        return
    raise AssertionError("Expected " + error.__name__)


def run(root):
    first, second = [pub.export(root, tag) for tag in ("drill-A", "drill-B")]
    ma, _ = pub.verify(first)
    mb, rows = pub.verify(second)
    assert first != second and ma["files"] == mb["files"]
    print("PARQUET_OK", len(rows), "tables", sum(map(len, rows.values())), "rows")
    with tempfile.TemporaryDirectory() as work:
        import shutil
        bad = shutil.copytree(second, Path(work) / second.name)
        (bad / "assets.parquet").write_bytes(b"broken")
        expect(ValueError, pub.verify, bad)
    with database() as connect, connect() as writer, connect() as reader:
        for path in ("role_a/001_namespaces.sql", "role_a/002_team.sql",
                     "role_a/003_dashboard.sql", "role_a/003_dashboard.sql"):
            sql = (ROOT / path).read_text()
            writer.execute("\n".join(s for s in sql.splitlines() if not s.startswith(chr(92))))
        reader.execute("SET ROLE grr_p4")
        expect(psycopg.errors.InsufficientPrivilege, reader.execute,
               "SELECT serving.publish_dashboard('blocked')")
        expect(psycopg.errors.InsufficientPrivilege, reader.execute,
               "UPDATE serving.dashboard_current SET release_id=release_id")
        expect(psycopg.errors.RaiseException, pub.activate, writer, "unknown")
        print("ROLE_AND_MIGRATION_OK")
        a = pub.stage(writer, first)
        pub.activate(writer, a)
        pinned = current(reader)
        assert pinned == a
        with patch.object(pub, "readback", side_effect=ValueError("injected staging failure")):
            expect(ValueError, pub.stage, writer, second)
        assert current(reader) == a
        assert writer.execute("SELECT count(*) FROM ops.dataset_releases").fetchone() == (1,)
        b = pub.stage(writer, second)
        assert current(reader) == a
        with writer.transaction(force_rollback=True):
            pub.activate(writer, b)
            assert current(writer) == b and current(reader) == a
        assert current(reader) == a
        print("STAGE_AND_SWITCH_FAILURE_OK")
        pub.activate(writer, b)
        assert current(reader) == b
        pub.readback(reader, ma)
        pub.readback(reader, mb)
        assert pub.stage(writer, second) == b
        pub.activate(writer, b)
        assert reader.execute("SELECT count(*) FROM serving.dashboard_rows").fetchone()[0] == 2 * sum(map(len, rows.values()))
        assert reader.execute("SELECT count(*) FROM serving.active_release").fetchone() == (0,)
        pub.activate(writer, pinned)
        assert current(reader) == a
        print("PARITY_REPLAY_ROLLBACK_OK", a, b)
    print("D02_OK")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Do not disable drill assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=ROOT / "outputs/d02")
    run(parser.parse_args().output)
