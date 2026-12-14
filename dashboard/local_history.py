"""Start an isolated local PostgreSQL 16 dashboard. No shared credentials used."""
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from grr.serving.historical_db import publish


def docker(*args, **kwargs):
    return subprocess.check_output(["docker", *args], text=True, **kwargs).strip()


def main():
    downloads = Path.home() / "Downloads"
    scores = os.getenv("GRR_HISTORICAL_ARCHIVE", downloads / "grr-march25-scores.tar.gz")
    assets = os.getenv("GRR_VALIDATION_ARCHIVE", downloads / "GRR_Person3_Core_Retrospective_Dashboard_Handoff.zip")
    for path in (scores, assets):
        if not Path(path).is_file():
            raise FileNotFoundError(path)
    admin, reader = secrets.token_hex(24), secrets.token_hex(24)
    container = docker("run", "--rm", "-d", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD",
                       "--label", "grr=retrospective", "postgres:16", env=dict(os.environ, POSTGRES_PASSWORD=admin))
    try:
        port = docker("port", container, "5432/tcp").split(":")[-1]
        base = dict(host="127.0.0.1", port=port, dbname="postgres")
        for _ in range(60):
            try:
                conn = psycopg.connect(**base, user="postgres", password=admin, autocommit=True, connect_timeout=2)
                break
            except psycopg.OperationalError:
                time.sleep(.5)
        else:
            raise RuntimeError("Local PostgreSQL did not start")
        with conn:
            conn.execute(sql.SQL("CREATE ROLE grr_reader LOGIN PASSWORD {}").format(sql.Literal(reader)))
            conn.execute("""CREATE SCHEMA retrospective;
                CREATE TABLE retrospective.observations (
                    release text, dataset text, item text, body text NOT NULL CHECK (body IS JSON),
                    PRIMARY KEY (release,dataset,item));
                CREATE TABLE retrospective.current_snapshot (
                    singleton boolean PRIMARY KEY CHECK(singleton), release text NOT NULL, published timestamptz NOT NULL);
                REVOKE CREATE,TEMP ON DATABASE postgres FROM PUBLIC;
                GRANT USAGE ON SCHEMA retrospective TO grr_reader;
                GRANT SELECT ON ALL TABLES IN SCHEMA retrospective TO grr_reader;""")
            release, count = publish(conn, scores, assets)
            print("HISTORICAL_DB_OK", release, count, flush=True)
        env = dict(os.environ, GRR_BACKEND="historical_postgres", PORT=os.getenv("PORT", "8504"),
                   GRR_READER_DSN=make_conninfo(**base, user="grr_reader", password=reader))
        if "--test" in sys.argv:
            subprocess.run([sys.executable, "tests/serving/check_history.py"], env=env, cwd=ROOT, check=True)
        else:
            subprocess.run(["bash", "dashboard/run.sh"], env=env, cwd=ROOT, check=True)
    except KeyboardInterrupt:
        pass
    finally:
        docker("stop", "-t", "3", container)


if __name__ == "__main__":
    main()
