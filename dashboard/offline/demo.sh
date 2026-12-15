#!/bin/bash
set -eu
cd "$(dirname "$0")"
shasum -a 256 -c SHA256SUMS >/dev/null
export GRR_BACKEND=historical
export GRR_HISTORICAL_ARCHIVE="$PWD/inputs/grr-march25-scores.tar.gz"
export GRR_VALIDATION_ARCHIVE="$PWD/inputs/GRR_Person3_Core_Retrospective_Dashboard_Handoff.zip"
export GRR_SENSITIVITY_ARCHIVE="$PWD/inputs/GRR_Person3_Calibration_300_to_60_Dashboard_Handoff.zip"
python_bin="${GRR_PYTHON:-.venv/bin/python}"
if [[ "${1:-}" == check ]]; then exec "$python_bin" -B rehearse.py; fi
exec "$python_bin" -B -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port "${PORT:-8503}" --server.headless true --browser.gatherUsageStats false --theme.base light
