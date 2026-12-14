# Historical demo · Global Risk Radar

Keep this archive within the project team. It contains historical handoffs. On a fresh system, install dependencies once using Python 3.11 before disconnecting.

```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements-dashboard.txt
bash demo.sh check
bash demo.sh
```

On the presentation Mac, reuse the installed environment by setting `export GRR_PYTHON="$HOME/Desktop/GlobalRiskLadar/.venv/bin/python"` in the extracted folder. Run the last two commands and open http://127.0.0.1:8503. Stop with Ctrl+C.

1. Start in Regional scores. March 25, 2024 has 389 numeric Core scores. Switch from cells to countries. Missing values reflect support or history limits. GKG has no numeric scores.
2. Select Asset validation. These are separate 2024 retrospective results. Show Rankings, then Traffic & exposure for one asset. Explain the historical window and missing coverage.
3. Open Alert feed. Reference crossings are retrospective and draft. They are not operational alerts.
4. Open benchmarks/evidence/d06/scaling.svg. Two executors reduced median Spark processing time by 35.35% on this one workload. The replay numbers in benchmarks/D07.md are local and exclude live source delay.

The offline package includes historical views only. Full raw benchmark records and the synthetic dashboard workflow remain in the project checkout.
