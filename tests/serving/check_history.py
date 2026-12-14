"""Run through dashboard/local_history.py --test with the verified private archives."""
from pathlib import Path
import os
import sys
import psycopg
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path("src").resolve()))
from grr.serving.historical_db import current, read
dsn = os.environ["GRR_READER_DSN"]
release, _ = current(dsn)
groups, data = read(dsn, release)
assert sum(map(len, groups.values())) == 9444
assert len(data["assets"]) == 48 and len(data["exposure"]) == 17568
assert sum(x["score"] is not None for x in data["exposure"].values()) == 218
assert len(data["disruptions"]) == 41
print("COUNTS_OK", {k: len(data[k]) for k in ("traffic", "labels", "exposure")})
with psycopg.connect(dsn) as conn:
    for table in ("observations", "current_snapshot"):
        for verb in ("INSERT", "UPDATE", "DELETE", "TRUNCATE"):
            assert not conn.execute("SELECT has_table_privilege(%s,%s)", ("retrospective."+table, verb)).fetchone()[0]
print("READ_ONLY_OK")
app = AppTest.from_file(str(Path("dashboard/app.py").resolve()), default_timeout=30)
def run():
    app.run()
    assert not app.exception and not app.error, (list(app.exception), list(app.error))
    print("VIEW_OK", [m.value for m in app.metric])
run()
assert app.metric[0].value == "283" and app.table
app.radio[0].set_value("Countries")
run()
assert app.metric[0].value == "106"
app.selectbox[0].set_value("gkg")
run()
assert app.metric[0].value == "0"
app.radio[0].set_value("H3 cells")
run()
assert app.metric[0].value == "0"
app.segmented_control[0].set_value("Asset validation")
run()
assert app.metric[1].value == "218" and len(app.dataframe[0].value) == 48
app.radio[0].set_value("Traffic & exposure")
run()
assert len(app.dataframe[-1].value) == 366
app.radio[0].set_value("Alert feed")
run()
assert app.metric[-1].value == "0"
os.environ["GRR_READER_DSN"] = "host=127.0.0.1 port=1 dbname=postgres"
app.button[0].click()
run()
assert app.warning
os.environ["GRR_READER_DSN"] = dsn
app.button[0].click()
run()
assert not app.warning
print("REFRESH_RECOVERY_OK")
