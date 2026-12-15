#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
exec .venv/bin/python -m streamlit run dashboard/app.py \
  --server.address 127.0.0.1 --server.port "${PORT:-8501}" \
  --server.headless true --browser.gatherUsageStats false \
  --theme.base light --theme.primaryColor '#244fc5' --client.toolbarMode minimal
