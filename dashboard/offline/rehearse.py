import os
from pathlib import Path
import sys
dashboard = Path("dashboard").resolve()
sys.path.insert(0, str(dashboard))
from streamlit.testing.v1 import AppTest
app = AppTest.from_file(str(dashboard / "app.py"), default_timeout=45)
def check():
    app.run()
    if app.exception or app.error:
        raise ValueError((app.exception,app.error))
check()
app.radio[0].set_value('Countries')
check()
app.selectbox[0].set_value('gkg')
check()
app.segmented_control[0].set_value('Asset validation')
check()
for view in ['Traffic & exposure','Alert feed']:
    app.radio[0].set_value(view)
    check()
if Path(os.environ["GRR_SENSITIVITY_ARCHIVE"]).is_file():
    app.segmented_control[0].set_value("Calibration sensitivity")
    check()
    assert [m.value for m in app.metric] == ["0", "0", "0", "0"]
    app.selectbox[1].set_value(60)
    check()
    assert [m.value for m in app.metric] == ["194", "5", "0", "0"]
print('DEMO_CHECK_OK')
