# B10 follow-up: readable A09 replay snapshot

The shared HDFS path `/tmp/grr-yp2933-hk4469-gPJry5/a09` is now readable under `hk4469_nyu_edu`. Its frozen Bronze version is **1** and deliveries version is **0**. This resolves the shared-input access blocker; the earlier protected `/user/...` denial remains a historical observation about a different path.

The owner's offline check passed on NYU: **50 Events, 50 Mentions, 110 deliveries, 10 duplicates, zero transport quarantine**. Payload SHA-256s, record IDs, decoded envelopes and Kafka offsets matched the replay reference. The sample contains the first ten rows per feed across five March 25, 2024 release slots, 00:00–01:15 UTC. These are sampled historical records in a streaming drill, not complete source-file or daily coverage.

The B01 parser accepted **100/100** canonical rows with **zero rejects**. The bounded B10 adapter produced **113** rolling region/endpoint status rows. Five source-slot replay batches matched the canonical batch exactly, including committed retries. Local Windows and NYU Python runs produced identical parsed records and scores; both persisted checkpoint sets reopened and recomputed successfully. The NYU integration process exited 0. No Spark/YARN or live Kafka job was launched, and no private checkpoint was resumed.

All 113 scores remain null: no baseline snapshots/warm-up were supplied and sampled records cannot prove complete windows. `data_mode=replay`, incomplete coverage, missing baselines, provisional status and disabled alerts remain explicit. Replay groups use original provider slots; illustrative send timestamps do not become historical availability. Kafka offsets are audited separately rather than used as a global cross-topic clock.

The actual input exposed a Windows-only checkpoint regression: canonical JSON was written as UTF-8 but read using the default locale. Accented text then failed its hash check. The reader now explicitly uses UTF-8 for checkpoint/snapshot JSON and JSONL/request input. A Unicode round-trip/retry regression test was added. The full local suite passed **213 tests in 39.427 seconds**; all **29 B10 tests** passed. The original B10 immutable release and its archived implementation remain unchanged and still pass readback.

Receipts, exact hashes, versions and limitations are in [the integration record](B10_A09_INTEGRATION.json). Inputs, local/NYU outputs, test logs, prior reports and the exact uploaded code ZIP are under `artifacts/b10/a09-20261208/`. Reproduce into a new directory with the project virtual environment:

```powershell
& .\.venv\Scripts\python.exe scripts/check_a09_intraday.py --project . --snapshot artifacts/b10/a09-20261208/source/a09 --output NEW_OUTPUT_DIRECTORY
```

This completes the frozen A09-to-parser-to-bounded-B10 integration check. A production Kafka/Spark bridge, distributed transactions/state, same-slot calibration, method freeze and teammate acceptance remain pending. Nothing was committed, pushed, or sent to teammates; B11 has not started.
