# B10 rolling intraday reference and baseline rollover

B10's bounded local reference, durable file micro-batch adapter and validation passed on December 8, 2026. Live A09 Kafka/Spark integration and downstream acceptance remain pending. This is a proposed method; every output is provisional, every threshold/crossing is null, and alerts are disabled.

## Calculations and clocks

At each UTC quarter-hour endpoint t, the source cohort is [t-24h,t). The lower bound is included and t is excluded, including a revision arriving exactly at t. Source availability determines inclusion; original occurrence dates and operational replay send times do not. The source selector runs before the window filter, preserving B02's version rule. Same-UTC-availability-day event/Mention joins remain the proposed B02 policy, even when the rolling window spans two dates.

Volume and severity use the B06 event/document arithmetic. Tone resolves distinct documents over the whole rolling region/window: a document observed on both dates is counted once. Eligible H3/country assignments still use B03. Coverage must explicitly span the whole window; a missing file gap leaves diagnostic raw values but excludes the feature from scoring/history. Support gates match B07, including distinct documents attached to valid-severity events.

V/S/T histories comprise same-slot windows ending on the preceding 90 calendar dates, not the preceding 90 rows. At least 60 eligible values are required; standard deviation is sample SD, and zero variance uses the existing 1e-12 equality tolerance. Versions must be known by snapshot cutoff. Missing dates are not filled. No real historical windows are invented.

Persistence uses B07 P for the last completed UTC day: its raw count uses daily V z-values on d-7 through d-1, then its own prior daily persistence baseline. It never substitutes partial current-day or rolling V. At midnight, the preceding day's reference may not yet be available; that component and score remain null until an eligible snapshot exists. This carries forward B07's conservative knowledge-clock assumption, not a claim of historical first observation.

## Snapshots, replay and restarts

`intraday.py` builds content-addressed snapshots keyed by region, UTC slot, target endpoint, version, knowledge and availability. Selection requires availability no later than the request cutoff. Exact target date/slot is fresh. A prior same-slot snapshot is explicitly stale and its ID remains visible; stale/missing snapshots do not enable a score. A newly eligible version is selected after rollover and restart.

These reference snapshots use `availability_clock=reference_replay_not_proven_historical_publication`. Simulated November availability is not evidence that this code was published in November. Actual private local publication is recorded separately in the release manifest's `published_at_utc`.

`intraday_store.py` is a bounded local file micro-batch adapter, capped at 10,000 cumulative typed source deliveries. It stores cumulative raw typed sources, selected snapshots, features, scores and a linked commit ID in one atomic JSON transaction. A new process reloads the snapshot registry every batch. Retry of a committed batch returns its original result; changed requests, sequence gaps, source conflicts and endpoint rewinds fail. Incomplete temporary files do not become commits. Atomic publication fsyncs the file and uses a no-overwrite hard link on a local filesystem. This is tested for process interruption/retry; power-loss and network-filesystem guarantees have not been established. Retention and a distributed checkpoint adapter are separate integration work.

`intraday_batch.py` exposes snapshot/batch/verify commands. Its verifier reopens the linked commits and recomputes features from the persisted typed sources and scores from the pinned snapshots. Score IDs are deterministic across batch/replay; transaction IDs include timings and differ across runs. A user-defined checkpoint namespace must remain dedicated to one source/mode/model/scenario.

## Observed validation

The complete local suite passed **212 tests in 45.985 seconds**, including 28 new B10 tests. They cover the exact t-24h/t boundaries, endpoint revisions, future-source injection, source versus occurrence clocks, same-document tone across midnight, missing file intervals, 59/60 histories, distinct severity support, zero variance, same-slot/date selection, delayed publication, completed persistence, restart, conflicting retry, atomic collision, checkpoint gaps and daily-threshold contract rejection. Numerical standardization and sigmoid were also calculated independently with Python statistics/math.

Three endpoints were checked: November 28 23:45, November 29 00:00 and November 29 00:15 UTC. Batch and two replay micro-batches produced identical features/scores, and committed retries were identical. The final release readback checked 183 inventoried files and archived implementation hashes, validated JSON schemas and recomputed all four checkpoint cases in a separate invocation.

* Real frozen B06/B07 inputs: 53 regions per endpoint, **159 score-status rows**, all scores null. The original 15-minute interval does not establish a full rolling day or warm-up.
* Synthetic current source: 20 typed events and 20 documents. Explicitly constructed 90-day rolling sufficient-statistic histories are correctness fixtures. Completed-day P comes from the existing computed B07 fixture. There are **3 score rows**, two numeric provisional scores; midnight is null because the newly completed daily P is not yet available.
* Review slices additionally include stale and missing baseline cases. They remain fixtures and are not extra real observations.

The immutable local manifest SHA-256 is `a3737a7319700c60316b9a30588c825b2bc1a5a1f26dc3b96880637cc38b98bb`. Input files were checked against their earlier producer inventories before reading. Earlier releases and code remain unchanged. `code-and-config.zip` preserves the executed implementation for later readers. Stage times are measured snapshot loading, feature calculation and scoring inside each commit; they exclude commit serialization, disk publication and cluster startup, so they are not end-to-end throughput benchmarks.

## Files and commands

Local release: `artifacts/b10/pilot-20261208/`; review slices: `artifacts/b10/review-exports-20261208/`; test/readback receipts: `artifacts/b10/checks-20261208/`. [Acceptance](B10_ACCEPTANCE.json) records exact hashes and current cluster status. [Contract](../../contracts/parsing-scoring/b10_intraday.schema.json) specifies rolling features, snapshots and score rows.

```powershell
& .\.venv\Scripts\python.exe scripts/check_intraday.py verify artifacts/b10/pilot-20261208
& .\.venv\Scripts\python.exe scripts/intraday_batch.py verify artifacts/b10/pilot-20261208/real/replay
```

To regenerate into a fresh directory, use `scripts/check_intraday.py build --project . --output NEW_DIRECTORY` with the project virtual environment. It requires the frozen local B06/B07 releases and retained source fixtures. For caller-driven requests, `intraday_batch.py snapshot REQUEST.json REGISTRY` accepts features_file, daily_baselines_file, region_kind/region_id, end, known_at, available_at and data_mode. `intraday_batch.py batch REQUEST.json REGISTRY CHECKPOINT` accepts events_file, mentions_file, batch_id, ordered endpoints, coverage, data_mode and requested_regions. File paths resolve relative to the request file. Input records are accepted B01 typed rows, not raw Kafka envelopes.

## Remaining integration and handoff

The same immutable bundle passed a separate readback under NYU account `hk4469_nyu_edu`, Python 3.11.14, in `/home/hk4469_nyu_edu/grr-b10-readback.SMs1owwl`. It checked all 183 files, recomputed all four replay/batch checkpoints and passed the 28 B10 tests in 0.985 seconds; readback and test exits were both 0. H3 4.5.1 and jsonschema 4.19.1 were installed only into that private task directory's `deps` folder. The downloaded receipts matched SHA-256 `8a845c62631bf82f119fbc487fd869c352f637816ffc1bc67b750102e6a95898`. This was a Python process on the cluster, not a new Spark/YARN or Kafka job.

Person 1's A09 Bronze stream is upstream of this adapter. A production bridge still needs a verified pinned Bronze/stream release, parsing/quarantine reconciliation, explicit per-feed coverage, durable distributed state/transactions, replay-clock mapping and a separate scenario namespace. Local file micro-batches do not establish a live Kafka/Spark streaming job. The earlier missing-folder check used the Linux filesystem. A subsequent `hdfs dfs -ls` confirmed `/tmp/grr-yp2933-hk4469-gPJry5` exists and is readable in HDFS; it contains the original `gdelt-20261128T2300Z-v1` pilot Bronze release at Delta 0. The spelling ending in `gPJry54` is absent in both namespaces. See [path correction](B10_HDFS_PATH_CHECK.json). The separate protected A09 stream remains inaccessible.

Person 4 receives window_kind/UTC slot/cutoff, source and snapshot IDs, explicit fresh/stale/missing states, source support, all four pre-sigmoid drivers and null reasons in prepared review samples. No message was sent. Daily thresholds must never be joined to these rows; same-slot calibration and owner approval are required before enabling any formal alert. Geography/theme/methodology and consumer acceptance remain pending. B11 and Git commit/push/PR have not started.

The direct A09 HDFS log listing exited 1 as `hk4469_nyu_edu`: `ls: Permission denied: user=hk4469_nyu_edu, access=EXECUTE, inode="/user/yp2933_nyu_edu":yp2933_nyu_edu:yp2933_nyu_edu:drwx------`. See [exact access check](B10_A09_ACCESS.json). Person 1 must provide a readable A09 stream release, pinned Delta version, coverage and replay-clock metadata before live integration can be validated. No permissions were changed.

## A09 access resolved and bounded integration verified

See [the A09 follow-up](B10_A09_INTEGRATION.md): the newly shared `/tmp/grr-yp2933-hk4469-gPJry5/a09` is readable; 100 parser rows and 113 score-status rows matched locally and on NYU. The UTF-8 checkpoint fix passed the full 213-test suite. Earlier access errors describe the historical protected path and have been superseded for the shared snapshot. Live Kafka/Spark bridge, calibration and consumer acceptance remain pending.
