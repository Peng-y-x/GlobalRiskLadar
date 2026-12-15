"""End-to-end D03 validation against disposable PostgreSQL and D02 Parquet."""
from datetime import date
import os
import secrets
from unittest.mock import patch

from drill import ROOT, database, pub
from psycopg import sql
from psycopg.conninfo import make_conninfo
from streamlit.testing.v1 import AppTest
import sys
sys.path.insert(0, str(ROOT / "dashboard"))
from grr.serving.adapters import database_reader, ParquetReader
from grr.serving.reader import Selection


def check_app(mode, folder, dsn, label):
    with patch.dict(os.environ, GRR_BACKEND=mode, GRR_OFFLINE_BUNDLE=str(folder), GRR_READER_DSN=dsn):
        app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=40).run()
        for name, marker in [("Trends", "11 days"), ("H3 heatmap", "Local H3 cell scores"),
                             ("Asset ranking", "Unranked"), ("Drivers", "Pre-sigmoid contributions"),
                             ("Alert feed", "11 days before")]:
            if name != "Trends":
                app.get("segmented_control")[0].select(name).run()
            assert not app.exception and not app.error, name
            body = " ".join(e.proto.body for e in app.get("html"))
            assert label in body and marker in body, (name, app.warning, body[:300])
            if mode == "postgres" and label == "Offline Parquet":
                assert "stale" in app.warning[0].value
            assert folder.name == app.code[0].value
        print("VIEWS_OK", mode, label)


def run():
    first, second = [pub.export(ROOT / "outputs/d02", tag) for tag in ("drill-A", "drill-B")]
    local = ParquetReader(first)
    with database() as connect, connect() as writer:
        for path in ("role_a/001_namespaces.sql", "role_a/002_team.sql", "role_a/003_dashboard.sql"):
            script = (ROOT / path).read_text()
            writer.execute("\n".join(s for s in script.splitlines() if not s.startswith(chr(92))))
        secret = secrets.token_hex(24)
        writer.execute(sql.SQL("ALTER ROLE grr_p4 PASSWORD {}").format(sql.Literal(secret)))
        dsn = make_conninfo(host="127.0.0.1", port=writer.info.port, dbname="grr",
                            user="grr_p4", password=secret)
        a, b = pub.stage(writer, first), pub.stage(writer, second)
        pub.activate(writer, a)
        check_app("postgres", first, dsn, "PostgreSQL")
        with database_reader(dsn) as pg:
            assert pg.metadata == local.metadata
            assert pg.conn.execute("SHOW transaction_read_only").fetchone() == ("on",)
            pub.activate(writer, b)
            for start, end in [("01-01", "12-31"), ("03-01", "03-31"), ("03-16", "03-16"),
                               ("07-03", "07-03")]:
                for kind, eligible in [("All", False), ("port", True), ("chokepoint", False),
                                       ("chokepoint", True)]:
                    q = Selection(a, date.fromisoformat("2024-"+start), date.fromisoformat("2024-"+end),
                                  "fixture_core", kind, eligible)
                    assert pg.read(q) == local.read(q), q
            for variant in ("core", "gkg"):
                assert pg.drivers(a, variant) == local.drivers(a, variant)
            assert pg.metadata["release"] == a
        with database_reader(dsn) as new:
            assert new.metadata["release"] == b
        print("PINNING_AND_PARITY_OK 16 selections, 2 driver variants")
    check_app("parquet", first, "", "Offline Parquet")
    check_app("postgres", first, dsn, "Offline Parquet")
    print("D03_OK")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Enable assertions")
    run()
