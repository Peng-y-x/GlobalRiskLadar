# D04 · Local W2 benchmark

This correctness run measures the existing Python B06 daily reference on two synthetic examples. It establishes the check that D05 must pass before engine timings can be compared. Do not use these fixture timings to claim ingest speed, cluster scaling, real throughput or alert freshness.

## Reproduce from the repository root

Use Python 3.11 on macOS or Linux. A separate benchmark environment is optional if the dashboard environment has the same dependencies.

```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements-benchmarks.txt
.venv/bin/python -B -m unittest discover -s tests/benchmarks -v
.venv/bin/python -B benchmarks/run.py --config benchmarks/w2.json
```

The tests deliberately trigger BENCHMARK_INVALID on corrupted output and timeout. Look for the final unittest OK. The actual CLI prints BENCHMARK_OK and a unique output directory. Pass that directory to benchmarks/verify.py. Run this command to verify the saved example instead.

```bash
.venv/bin/python -B benchmarks/verify.py benchmarks/evidence/w2-65ea6b86d3074823953ef50efcd3d76e
```

No database, cloud account or network data is needed. Do not reuse a run ID. To change timing settings, copy w2.json beside the original and edit repetitions, timeout_s or run_id. The reference engine uses a single serial worker, no configured memory cap and uncontrolled OS caches. Unsupported engines and resource configurations are rejected.

## What Person 3 can report

[Recorded run](/benchmarks/evidence/w2-65ea6b86d3074823953ef50efcd3d76e/summary.json) on macOS arm64, Python 3.11, December 13, 2026 local time. Four fresh processes read the same 11 event and mention records (30,991 uncompressed JSONL bytes). Each emitted two country-day rows with identical hashes. The handbook replay produced volume 0.5, severity 2 and tone 2. The shared-document case produced volume 0.5, severity 2 and tone 1. Distinct documents fell from three to two while the event-document pair count stayed at three. All values matched the existing hand-calculated fixture expectations.

After excluding iteration zero, the three measured runs had median reference compute time 2.24 ms and median process wall time 45.17 ms. These are local correctness-run diagnostics. The recorded Git HEAD predates the uncommitted D04 files. Use the recorded per-file hashes for attribution. A second teammate should reproduce the logical answers and hashes, not exact times.

## Evidence contract

- [w2.json](w2.json) pins [b06.json](b06.json), which freezes input and expected file hashes, output keys, UTC boundaries and cutoff. Staging verifies every file before timing the computation. Input rows and bytes count both JSONL feeds per case, including the replay. Coverage metadata and expected answers are excluded from those totals.
- [schema.json](schema.json) describes manifest.json, each results.jsonl record and summary.json. The saved config.json preserves original bytes. The manifest records code, configuration, environment, units, hashes, purpose and cost inputs. File timestamps are UTC. The input clock is separate from the machine clock.
- Each attempt has an iteration folder and a result row. Worker setup includes imports and model resources. Staging reads and hashes files. Parse decodes fixtures. Compute includes the existing as-of logic, geography, aggregation and output projection. Validation checks exact keys, counts, nulls and absolute numeric tolerance. Export serializes and flushes output. Commit renames the temporary file. Process wall time also includes interpreter startup and shutdown. Installation is outside the run.
- CPU seconds and peak resident bytes describe the worker process through output commit. Rates divide input amounts by compute seconds. Unmeasured or inapplicable network, cluster, spill, shuffle, GC, skew and billing metrics are null. They are never inferred from local runtime.
- A failed warm-up stops further attempts. Timeout observations are censored. Any failed attempt or digest divergence invalidates the timing summary. Setup failures such as a changed input manifest stop before an experiment starts. The verifier checks schema, input pins, output digests, answers and reported ranges against the saved rows.
- Generated runs live under ignored outputs/benchmarks. Only the small saved example is included for the report. Spark, DuckDB and streaming instrumentation belong to subsequent workloads.
