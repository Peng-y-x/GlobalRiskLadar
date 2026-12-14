# Person 1 handoff · 2026 core calibration inputs

Use **calibration-20261214-v1** on NYU Dataproc for the [B10 live calibration request](../parsing-scoring/LIVE_SCORING_READINESS.md). This closes the raw Events and Mentions history gap for the December 12–14 reference dates. Person 2 still needs to build and validate the current snapshot registry. No scores, approved thresholds or alert decisions ship with this release.

## Verify before processing

Start on the Dataproc master from an updated main checkout. Follow [team bundle verification](../../role_a/HANDOFF.md#1-verify-the-team-bundle) once in this shell to set `P` and `B`. Keep the original historical directory separate.

```bash
CAL="$P/formal/calibration-20261214-v1"
WORK=$(mktemp -d)
hdfs dfs -get "$CAL/closeout" "$WORK/closeout"
python3 role_a/verify_calibration.py "$WORK/closeout" --root "$CAL" --day 20261213
```

Expect `BRONZE_INDEX_OK calibration-20261214-v1 189 68545539 18144` and `RELEASE_OK gdelt-20261213-core-v1 217513 Delta 0` followed by the table path. The verifier checks the pinned SHA-256 inventory, every pair of source slots, per-feed totals, dates, the live continuation and the selected HDFS manifest. Stop if a check fails.

For a Spark read, use the current repository reader with the verified team dependencies.

```bash
export GRR_DELTA_JARS="$B/tools/delta-spark_2.12-3.3.3.jar,$B/tools/delta-storage-3.3.3.jar"
bash role_a/read_release.sh "$CAL/core/20261213/release.json"
```

The owner verified all three named read-only grants, 2,993 descendant permissions and a fresh HDFS download of the index. Peer readback is still pending. The sample has 61,293 Events and 156,220 Mentions. Return the two verification lines and the Spark application ID to Person 1. Each person should keep outputs and checkpoints under their own account.

## What was verified

| UTC scope | Evidence |
|---|---|
| June 8 through December 13, 2026 inclusive | 189 complete days, 18,144 quarter-hours, 36,288 ZIPs and zero missing feed slots |
| Daily Delta v0 | 18,476,836 Events + 50,068,703 Mentions = 68,545,539 records |
| December 12–13 overlap | 184 live manifests reconciled by file ID, row count and content digest. Use the daily copy once |
| December 14 before 22:15 UTC | 89 additional paired slots, 346,707 rows in the separate live index. This is a partial day |
| Historical diagnostic fragments | 292 previously withheld archives and 845,830 rows across 2022-11-10, 2022-11-11 and 2023-03-23. Excluded from coverage |

The daily index covers **[2026-06-08 00:00, 2026-12-14 00:00) UTC**. The source inventory is frozen in `closeout/scope.json`. ZIP sizes and source MD5s, record identifiers, original payload SHA-256s, counts, manifests and Delta file inventories were checked. The six most recent dates used Spark Delta conversion. The remaining dates used delta-rs conversion with a Delta readback per date and Spark verification over every active file, including native Spark Delta reads at batch boundaries. A Spark aggregation error in the second batch was fixed and the same dates passed the rerun. Only successful receipts count.

| UTC dates inclusive | Spark application suffix | Days | Rows |
|---|---|---:|---:|
| June 8 – Aug 10 | 16881 | 64 | 22,474,678 |
| Aug 11 – Oct 14 | 16878 | 65 | 23,945,551 |
| Oct 15 – Dec 7 | 16877 | 54 | 20,033,873 |
| Dec 8 – Dec 13 | 16873 | 6 | 2,091,437 |

- Index SHA-256 is `035f357a3339a29641f74d42813b259a6b4a972d3cc0e3872cff718ae4ef0c17`.
- `closeout/releases.csv` lists the daily manifests, Delta log hashes and Spark application IDs. `closeout/sources.csv` identifies each source archive.
- `closeout/code.csv` pins the processing scripts under `$CAL/provenance`. These are owner-side records. Use the reader above for consumption.
- `closeout/historical_gaps.csv` records 525 unsuccessful upstream checks across the frozen warm-up, evaluation and GKG scopes. These comprise 180 listed failures and 345 missing manifest entries. `diagnostics/` is deliberately outside the calibration index.

## Person 2 · Parsing and snapshots

1. Process only the 189 relative `release_json` paths in the verified index, joined to `$CAL`. Use a separate run ID and checkpoint. The historical launcher is pinned to the frozen evaluation. Read each Delta path with the manifest's `delta_version`. Reconcile counts and quarantine before using coverage for features.
2. Use `coverage.json` for the daily input. To extend past midnight, use every row of `live_tail.csv` with `$P/live-core-v1/manifests/<stamp>.json`. Check the raw manifest SHA-256, read its pinned Delta version and filter by that exact `release_id`. Use `coverage_with_live.json` only after all referenced slots reconcile. Continue at 22:15 UTC, checking the next paired slots for gaps. Never append overlapping live rows or scan the entire unfiltered live table.
3. Use source availability for [B10](../parsing-scoring/B10_INTRADAY.md) windows. For December 14 the 90 prior dates are September 15 through December 13. Require 60 eligible values per region, component and UTC slot. Use completed-day persistence, preserve nulls and record the snapshot ID, actual publication time and cutoff. Backfilled files cannot prove earlier snapshot availability. The separate 300-of-365 daily threshold rule remains unchanged.
4. Return input and quarantine totals, eligible-history counts, snapshot IDs and fresh, stale or missing states. Keep formal alerts disabled.

## Persons 3 and 4 · Validation and reporting

- **Person 3** keeps the frozen [2024 cohort and thresholds](../../reports/person3/retrospective-evaluation/README.md). The 218 supported core asset-days yielded at most 217 prior valid observations against a requirement of 300. All 41 episode outcomes remain unevaluable. Preserve the July 3 and September 1 core exclusions. Do not use later observations to calibrate 2024.
- **Person 4** can report complete raw history and the separate partial-day watermark. Show calibration as pending until Person 2 supplies eligible snapshots. Separate null metrics from zero, and keep these backfills out of Kafka throughput, latency and recovery benchmarks.
