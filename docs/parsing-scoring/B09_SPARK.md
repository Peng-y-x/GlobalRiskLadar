# B09 native Spark scoring and reference parity

The implementation and private pilot verification passed on NYU Dataproc on December 8, 2026. This is a draft private reference release, not an approved scoring model or canonical publication. Methodology/GKG/geography freeze and Person 3/4 acceptance remain pending. Every published row has alerts disabled.

## Observed execution

* Producer application: `application_1788279331828_14683`, Spark 3.5.3 / Python 3.11.14; launcher exit 0.
* Producer elapsed time: 111.24450929835439 seconds, including startup, input checks, bounded parity collection, writes and readback. It is not a throughput benchmark.
* Independent consumer: `application_1788279331828_14684`; all 12 tables, exact schemas/primary keys/counts and 61 producer files passed.
* Final private manifest SHA-256: `22ac4229659cf261513423b302fa103c390c1cbb41df9e78a6682661b93573b1`.
* Owner-private HDFS URI: `/user/hk4469_nyu_edu/global-risk-radar/scoring/b09-20261208-run2/release`; parent and release are mode 700.
* Release/run: `grr-b09-20261128-private-v1` / `b09-20261208`; format Parquet, Delta version null.

The separate consumer wrote the final release and root `_SUCCESS` hash only after verifying persisted data. Its launcher remained alive during shutdown after success; the task-owned process was verified by owner and script path, then SIGTERM was issued. Its recorded exit was 143 **after successful commit/readback**. This is retained in `launch_status.json` and the acceptance record rather than reported as a clean launcher exit.

The downloaded archive matched its cluster SHA-256 (`4f70265dadc15ae024e4920d557f9706c29e7339f8c85b282f70b6210a36a9e0`, 493,406 bytes). A separate Arrow 26.0.1 read verified all 63 final manifest files and all 1,001 persisted table rows locally, including typed dates/integer counts and unique keys. Full receipts are [producer parity](B09_DATAPROC_PARITY.json), [independent consumer](B09_DATAPROC_READBACK.json) and [acceptance](B09_ACCEPTANCE.json).

## Production code and benchmark separation

`src/grr/transform/spark_scoring.py` contains lazy native DataFrame transforms. It uses no Python UDFs, driver collection or reference implementation imports. Source events and Mentions are selected/deduplicated with deterministic availability/version windows; matching Mentions remain on the selected event's UTC availability day. Severity counts distinct event/documents, tone resolves within each region/day, and valid-severity document support uses a distinct union.

Geography is the pinned, source-version-keyed B03 ActionGeo dimension. This stage does not recompute H3 from broad centroids. B05 supplies already selected distinct article-region pairs as a separate pinned producer boundary; Spark aggregates coverage without multiplying theme/location tokens. Pending theme decisions stay disabled rather than becoming a zero-risk observation.

Baseline histories use calendar range joins and select the latest historical version known by each target, not the previous N rows. Native sample SD uses an exact min==max check for genuinely constant input histories, then the P02 equality tolerance only for the zero-SD current-value comparison. Persistence requires seven valid calendar-day V values and has its own prior-only baseline. Core/GKG scores use fixed required component sets and separate model/variant threshold histories. Thresholds use the exact order statistic and 300 prior valid scores; current-day values are excluded.

The first cluster run (`application_1788279331828_14682`) caught a real regression: partial distributed aggregation of identical 0.2 values left a tiny nonzero SD and produced a false standardized value. The exact-constant test fixed it without a variance epsilon or widened tolerance. Attempt 1 was never marked ready, its log is preserved, and the same constant-history fixture passed in the corrected run.

`scripts/run_spark_scoring_check.py` is the bounded loader/benchmark/parity harness. Its driver collection is capped at 10,000 rows and is separate from the production transforms. The full source history was supplied to both paths: Python reference output was chunked only to respect its output bounds. In particular, threshold-history counts were not reduced to the final displayed ten days. `spark_parity.py` rejects missing/duplicate keys, missing columns, bool/integer confusion, null/zero substitution, mismatched driver arrays and out-of-tolerance values.

## Frozen input and output counts

The real source is the immutable B04 Parquet release (manifest `8140cb533e88527ef8875b9e9db98dafeab36a242288af4a41989a452f963fa6`), ultimately Bronze `gdelt-20261128T2300Z-v1`, Delta 0. HDFS source-file digests were checked before calculation. Earlier B05/B06/B07/B08 manifests and producer files were pinned in the input lineage. The release covers only November 28, 2026, 23:00-23:15 UTC; a whole-day query does not make it complete daily history.

| Case | Table | Rows |
|---|---|---:|
| real | region_features | 53 |
| real | baselines | 265 |
| real | risk_scores | 106 |
| real | variant_comparison | 53 |
| real | gkg_coverage | 334 |
| synthetic 200-day history, final ten days | region_features / baselines / risk_scores / variant_comparison | 20 / 100 / 40 / 20 |
| handbook / shared-document examples | region_features | 1 / 1 |
| synthetic threshold golden cases | risk_scores | 8 |

All 106 real score/threshold/crossing fields are null, with missing-component/history reasons. The 334 GKG region/day groups are coverage only; none enables a real GKG signal. The real variant comparison preserves absent coverage as null and has no jointly eligible numerical score pair. The synthetic history has 20 jointly eligible core/GKG pairs; separate golden cases verify threshold equality, missing score, score without threshold and two reference crossings. Synthetic histories/standardized inputs remain explicitly `data_mode=fixture` and never imply real historical coverage.

All parity keys, integer counts, quality reasons and nulls match exactly. Largest numeric difference across checks: `1.4210854715202004e-14` (raw feature aggregation), within `1e-9` absolute and relative tolerance. Synthetic baseline maximum difference was `6.106226635438361e-16`; synthetic score/driver maximum was `7.105427357601002e-15`. Golden score checks matched exactly. Per-stage row counts/timings and every check are in the producer receipt.

## Private storage, clocks and provenance

`region_features`, `baselines` and `risk_scores` are typed Parquet datasets partitioned by `feature_day`, with compact one-file-per-case/table/day output in this pilot. Physical schemas are embedded in `release.json`, alongside exact file sizes/SHA-256 hashes, source lineage, code/config hashes and publication time. Native rows carry run/release IDs, draft schema versions, policy hashes, data mode and disabled alerts. Native daily feature IDs identify selected source versions and intentionally differ from Python's JSON content IDs; parity compares explicit logical keys/statistics, not unrelated hash encodings.

`known` is the inherited conservative reference knowledge cutoff, not proven historical publication/first-seen time. Spark timestamps are interpreted in the explicitly configured UTC session. Actual successful private availability is the final manifest's `published_at_utc`; it must not be substituted into original source cutoffs. The physical baseline join key is `(case, release_id, run_id, observation_id, component)`; score drivers are the aligned `required_components` / `contributions` arrays. Support counts and source observation IDs remain present. The manifest schema is additive and does not silently redefine earlier proposed production/serving contracts.

The exact executed code and all frozen benchmark inputs are preserved at `provenance/code-and-input.zip`, SHA-256 `5bd2570400755378958b54be9d26d3746f7e15d83043ece4b18b69b2d63e28e0`. Both candidate and consumer receipts are inventoried in the final manifest. Existing releases are never overwritten. `read_spark_scoring_release.py` is the owner-side candidate consumer/finalization gate; consumers of a ready release should first verify `release.json` against root `_SUCCESS`. The local verifier enforces that gate.

## Reproduce and read

On Dataproc, extract the preserved code/input archive into a fresh private directory, verify its `inventory.json`, put `bundle/inputs` into a fresh owner-private HDFS input path, and use a new output URI:

```bash
spark-submit --master yarn --deploy-mode client --num-executors 2 --executor-cores 2 --executor-memory 2g --driver-memory 2g --conf spark.dynamicAllocation.enabled=false scripts/run_spark_scoring_check.py --bundle bundle --input-uri NEW_PRIVATE_INPUTS --output-uri NEW_PRIVATE_OUTPUT --report producer_report.json --source-archive /absolute/path/grr-b09-native-20261208-r2.zip --source-archive-sha256 5bd2570400755378958b54be9d26d3746f7e15d83043ece4b18b69b2d63e28e0
spark-submit --master yarn --deploy-mode client scripts/read_spark_scoring_release.py NEW_PRIVATE_OUTPUT --report consumer_report.json --commit
```

The current frozen B04 HDFS input must remain accessible; the source release is not copied into this compact code archive. `requirements-spark.txt` pins the tested optional client version; NYU already supplies it. Local Java/PySpark were not installed on this laptop. The full local suite is 184 passing tests, including 12 new strict-parity/native-code checks.

Local downloaded release and export paths are listed in `B09_ACCEPTANCE.json`. In PowerShell, use the project virtual environment:

```powershell
& .\.venv\Scripts\python.exe scripts/verify_spark_scoring_local.py artifacts/b09/dataproc-20261208/release
```

## C05 / D05 handoff (prepared, not sent)

To regenerate the 22 frozen reference input files locally, run `scripts/prepare_spark_scoring_inputs.py --project . --output NEW_INPUT_DIRECTORY` with the project virtual environment. The referenced B04–B08 local artifacts must be present. The portable builder reproduced every original input file byte for byte; the executed Spark archive remains preserved unchanged.

`artifacts/b09/review-exports-20261208/` contains real, synthetic-history and golden `risk_scores.jsonl` slices, real variant/coverage rows and a hash-pinned handoff manifest. Files retain native schema, data mode, source/run/release IDs, null reasons and driver contributions. They are small query/contract examples, not a claim of benchmark throughput or eligible historical alerts. C05 assets/exposure/asset thresholds remain Person 3's responsibility; D05 serving acceptance remains Person 4's. No teammate message has been sent.

Owner-only HDFS access, peer-account consumer acceptance, P02/GKG/geography freeze, long historical input, canonical publication and formal evaluation remain pending. B10/B11 are separate next stages. No commit, push or PR has been made.
