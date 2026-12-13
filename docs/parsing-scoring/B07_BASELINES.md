# B07 calendar baselines and persistence

The bounded local reference implementation is verified. The configuration remains draft, real history is insufficient, and owner/consumer acceptance is pending. This stage does not calibrate risk scores or alerts. B08/B09 remain separate future tickets.

## Calendar and support policy

Each region/component/day baseline uses eligible values on calendar dates `[d-90,d)`. The current date is excluded. Missing dates stay absent; they are not replaced with zeros or with earlier rows outside the interval. Rows retain observed, missing, ineligible and valid counts plus the exact valid history dates/source observation IDs. Mean and sample standard deviation (`ddof=1`) are descriptive even below the minimum; z is null until 60 valid prior days and an eligible current value exist. Zero SD produces z=0 only when the current value equals the mean within absolute tolerance `1e-12`; otherwise it produces null and `zero_variance_new_value`.

Draft P02 support gates are 20 events/10 documents per country-day and 5/3 per cell-day. V requires all eligible events and distinct region documents; S requires valid-severity events and distinct documents attached to those events; T requires event support and valid distinct tone-document support. B06 `event_support` is used to derive the distinct S document count; repeated documents across events do not inflate that count. An incomplete daily input is ineligible for every component. Current raw values remain visible for diagnostics even when support fails. These per-component interpretations are explicitly proposed and still require owner review.

G requires at least three evaluable articles. Real G is disabled pending actual theme approval. Synthetic G is allowed only in an explicit `fixture_only` envelope on fixture features; these values do not approve a real dictionary. The five component rows are V/S/T/P/G, with G's pending state visible rather than represented as zero.

## Knowledge and versions

B06 is a private reference without a measured publication timestamp. B07 conservatively uses each feature's `as_of_cutoff` as its knowledge bound and never claims it is historical first-seen/publication time. Source/version IDs and feature content hashes remain explicit. Histories select the latest version known by the target feature's own knowledge bound, breaking ties deterministically by feature ID and observation ID. A prior standardized value retains its selected source version's own knowledge bound. Later corrections therefore cannot enter an earlier target version. New restated input versions produce separate reference results; B11 is responsible for full late-data repair/publication rules. All cutoffs are UTC, incomplete inputs stay ineligible and future knowledge/day rows cannot alter earlier calculations.

## Persistence and warm-up

Raw P counts standardized volume V strictly greater than 2 across `[d-6,d]`. All seven calendar dates must have valid V. Missing/unsupported days make raw P null. P is then standardized against its own prior 90 calendar days, again requiring 60 valid prior raw P values. First supported raw and standardized dates are recorded by region and component in `warmup.jsonl`; these are reference computation coverage, not proven historical publication dates.

The handbook vector `[2.1, 2.0, -1, 3, 0, 0.5, 2.2]` returns raw P=3. In a synthetic uninterrupted supported series, first V/S/T/G standardization occurs at day offset 60, first raw P at offset 66, and first standardized P at offset 126. Actual gaps, support failures and zero-variance new values can delay these dates. The handbook's roughly 552-day alert-history planning budget also includes later scoring/threshold warm-up; it does not prove that a calendar span alone supplies eligible history.

## Inputs, schema and output

`b07_baseline_snapshot.schema.json` is an additive draft contract, distinct from the older unused `baselines.schema.json` publication proposal. The input envelope holds a typed B06 feature, distinct valid-severity document support, and nullable fixture-only GKG evidence. Baseline rows contain raw/eligible status, mean, sample SD, z/null, history counts/dates/IDs, persistence's seven source IDs/z-values, policy hash and quality reasons. All region IDs are strings in country/cell namespaces; support/history counts are integers; mean/SD/z values are nullable finite numbers. Every row and snapshot has a deterministic content ID. `scoring_enabled` remains false.

The bounded CLI accepts up to 10,000 observations and queries of up to 31 UTC days while retaining older input history. It can combine multiple B06 packets from one producer state/data mode using repeated `--daily-packet`. It verifies each with its matching archived B06 reader before ingestion. A synthetic JSONL path is separately labelled fixture and cannot contain real/replay rows. Output directories must be new. This is a reference implementation, not the B09 Spark path.

## Observed results

Real input: B06 snapshot `5157bda649db83707886d8f5eca6ce76ea55b08cd848722faabd3be5f8897233`, 53 partial feature rows, from Bronze release `gdelt-20261128T2300Z-v1`, Delta 0. November 28 input coverage remains only 23:00-23:15 UTC. B07 produces **265 component rows across 53 regions**, with **zero nonnull standardized V/S/T/P/G values**. Every region's first eligible raw/standardized dates remain null. History counts, explicit incomplete-day/insufficient-history states, pending GKG approval and missing persistence are retained. No real historical rows have been manufactured.

Synthetic input: 200 aggregate days for a variable country series and a constant H3 cell series (400 clearly labelled fixture observations). The final ten-day query produces 100 component rows, 20 standardized values for each V/S/T/P/G. Exact warm-up dates are July 12 (first V z), July 18 (first raw P), and September 16 (first P z), 2026, based solely on the invented May 13 start. A separate NumPy calendar calculation agrees on all 100 valid-day counts, means, sample SDs, raw P, z values and nulls; maximum numeric absolute difference is `4.440892098500626e-16`, below `1e-9` absolute/relative tolerance.

The 23 B07 tests cover exact d-90/d-1 inclusion and d exclusion, missing days, 59/60 valid days, support boundaries, null/current eligibility, constant history/equality tolerance, strict persistence comparison, all-seven requirement, first warm-up dates, future/replay/order invariance and later revisions. Full-suite logs, code/config hashes, archived-reader checks and receipts are recorded in `B07_ACCEPTANCE.json` and `artifacts/b07/checks-20261207/`.

## Reproduce in PowerShell

```powershell
& .\.venv\Scripts\python.exe -m unittest discover -s tests -v
& .\.venv\Scripts\python.exe scripts/build_baselines.py --daily-packet artifacts/b06/pilot-20261207-final --daily-code-archive artifacts/b06/checks-20261207/b06-code.zip --output artifacts/b07/new-real-reference --start 2026-11-28T00:00:00Z --end 2026-11-29T00:00:00Z --cutoff 2026-11-29T00:00:00Z
& .\.venv\Scripts\python.exe scripts/build_baselines.py --fixture-jsonl tests/fixtures/b07/history.jsonl --output artifacts/b07/new-fixture-reference --start 2026-11-19T00:00:00Z --end 2026-11-29T00:00:00Z --cutoff 2026-11-29T00:15:00Z
& .\.venv\Scripts\python.exe scripts/build_baselines.py --verify artifacts/b07/new-real-reference
& .\.venv\Scripts\python.exe scripts/build_baselines.py --verify artifacts/b07/new-fixture-reference
& .\.venv\Scripts\python.exe scripts/audit_baseline_fixture.py artifacts/b07/new-fixture-reference
```

Saved packets are `artifacts/b07/pilot-20261207/` and `fixture-20261207/`. The installer archives the matching B07 reader state under the checks directory and verifies readback after extraction. After future source changes, extract that archive into a new directory and run its `scripts/build_baselines.py --verify` against the absolute packet path using the project virtual environment. Prior B04/B05/B06 release/packet files are preserved.

## Remaining acceptance and handoff

Review support and knowledge/version interpretations with the method/validation owners before freeze. Acquire verified complete daily/historical coverage, then derive real first-valid dates from actual counts. Person 3/4 consumer acceptance, B08 scoring, B09 distributed parity and durable publication remain pending. The real nulls and synthetic examples are prepared for handoff; no teammate message has been sent. No commit, push, PR or B07 Dataproc run is claimed.
