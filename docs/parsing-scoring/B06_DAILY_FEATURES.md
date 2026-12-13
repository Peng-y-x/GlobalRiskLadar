# B06 reference daily features

The local implementation and verification are complete. P02 methodology/geography freeze and Person 4 DuckDB W2 acceptance remain pending. All features are draft reference outputs with scoring disabled. B07 support gates/baselines and B09 Spark parity are separate future stages.

## Calculations and grain

One row represents country/cell and UTC availability day. Existing B02 source-version selection chooses the latest eligible event before filtering the query window, using stable tie-breaks. Matching Mentions must be inside the window, on the selected event's UTC availability day and no later than cutoff. Event occurrence date is retained in `event_support.jsonl`; it does not determine the feature day. Availability remains the documented provider-time proxy, not proof of historical first observation.

* `volume_raw = conflict_event_count / event_count`, where conflict means QuadClass 3 or 4. All eligible distinct event IDs remain in the denominator, including missing QuadClass (reported separately).
* `severity_raw = severity_numerator / severity_denominator`. For each event with valid Goldstein and at least one eligible distinct document, its contribution is `m * -Goldstein`, with document weight `m`. Invalid Goldstein excludes only that event's severity weight.
* `tone_raw = -tone_sum / tone_document_count`. Resolve latest document observations **after restricting to a region and day**. A document on multiple events contributes once for that region/day, while it can still contribute once to each event's severity weight. Latest null tone is omitted without falling back to an older valid value. Numeric zero remains valid.

Zero denominators yield null features and explicit reasons. Sufficient statistics remain zero/count values so the absence is inspectable. Raw counts and features do not apply B07 minimum-support gates. GKG coverage/signals are separate B05/B09 inputs; no fabricated zero GKG counts are attached to core rows.

Multi-day queries keep tone deduplication inside each day. A later eligible event revision can move the selected event to another availability day under the existing B02 draft rule; it is not counted twice. No missing day or region is implicitly filled. Explicit requested empty regions are supported by the library for null-case fixtures, with zero counts and null features, never an artificial zero-valued feature observation. Queries are bounded to 31 UTC days and 10,000 input rows in this reference CLI; this is not the distributed implementation.

## Typed outputs

`contracts/parsing-scoring/b06_daily_snapshot.schema.json` specifies the full snapshot and row contracts. Event/document/support counts are nonnegative integers; numerators and sums are finite numeric values; raw feature values are nullable doubles; days are ISO dates; timestamps are explicit UTC; H3 and all source/document IDs are strings. Each row includes cutoff, latest included availability, configuration/geography/feature-policy hashes, coverage status and quality reasons. `feature_id` hashes the semantic row. The packet manifest records exact code/config/schema and source/output file hashes. Operational data release/run identifiers remain in source provenance; a private reference does not invent a published scoring release or publication time.

`features.jsonl` has the raw feature rows. `event_support.jsonl` preserves the selected event source/version, occurrence date, QuadClass, Goldstein and distinct-document IDs/weight per feature. `document_support.jsonl` preserves the chosen region/day tone, source observation and all contributing Mention IDs/event keys. Frozen accepted B01 source rows are included in the packet for reconstruction. Source raw/parser fields are not rewritten.

## Exact synthetic examples

The directly readable `tests/fixtures/b06/handbook/` has two events with Goldstein -4 and +2 and document weights 2 and 1, one conflict event, tones -3, +1, -4, plus an exact replay of one Mention. Hand-calculated results are volume **0.5**, severity **2** (numerator 6 / denominator 3), and tone **2** (sum -6 / three documents).

The separate `shared-document/` example has three event/document pairs but only two distinct region/day documents. Severity remains **2**; tone becomes **1** from tones -3 and +1. Each fixture has `expected.json` and explicit synthetic coverage. Full unit tests also cover zero events, valid zero sentiment/severity, invalid fields, latest null without fallback, no documents, orphans, two regions, day boundaries, late files, deterministic revisions, input order/replay and future-data invariance. Fixture-only complete-day coverage must never be reported as real coverage.

## Observed real pilot

The parent is B04 `grr-silver-20261128T2300Z-private-v1`, SHA-256 `8140cb533e88527ef8875b9e9db98dafeab36a242288af4a41989a452f963fa6`, sourced from `gdelt-20261128T2300Z-v1`, Bronze Delta 0. B06 requests November 28 as a UTC day with cutoff November 29 00:00 UTC, matching the frozen B04 selection.

Observed: 236 selected events, 906 Mentions, 257 matched Mentions, 649 orphans; 378 event/region support rows; 120 region/day/document support rows; **53 feature rows (20 countries and 33 cells)**. All 53 have nonnull diagnostic v/s/t values, but **zero rows have complete daily coverage**. Source coverage is only November 28 23:00-23:15 UTC. A single slot cannot establish a full daily observation, historical baseline or calibrated risk score. All rows include `incomplete_day_coverage` and `methodology_not_frozen`; scoring remains false.

A fresh process verified packet hashes, full JSON Schema, unique keys, source reconstruction and dataset equality. An independent SQLite SQL aggregation from the frozen B04 selected tables matched all region/day keys, integer support counts and nulls. Maximum numeric absolute difference was `2.842170943040401e-14`, below both declared absolute/relative tolerances of `1e-9`. This is reference aggregation evidence, not DuckDB W2 or Spark parity. The B04 parent manifest was unchanged.

## Reproduce

From the project root in PowerShell:

```powershell
& .\.venv\Scripts\python.exe -m unittest discover -s tests -v
& .\.venv\Scripts\python.exe scripts/build_daily_features.py --fixture-directory tests/fixtures/b06/handbook --fixture-coverage tests/fixtures/b06/handbook/coverage.json --output artifacts/b06/new-handbook --start 2026-11-28T00:00:00Z --end 2026-11-29T00:00:00Z --cutoff 2026-11-29T00:15:00Z
& .\.venv\Scripts\python.exe scripts/build_daily_features.py --silver-release artifacts/silver/grr-silver-20261128T2300Z-private-v1 --output artifacts/b06/new-private-pilot --start 2026-11-28T00:00:00Z --end 2026-11-29T00:00:00Z --cutoff 2026-11-29T00:00:00Z
& .\.venv\Scripts\python.exe scripts/build_daily_features.py --verify artifacts/b06/new-private-pilot
& .\.venv\Scripts\python.exe scripts/audit_daily_pilot.py artifacts/silver/grr-silver-20261128T2300Z-private-v1 artifacts/b06/new-private-pilot
```

Use fresh output directories; overwrite is refused. Saved output is `artifacts/b06/pilot-20261207-final/`. Receipt/log paths, fixture packets, commands, code versions and hashes are in `B06_ACCEPTANCE.json` and `artifacts/b06/checks-20261207/`. These bounded packets are separate from the immutable B04 Parquet release; no B06 Dataproc run or canonical publication is claimed.

The reference readers require their recorded code/config state. The installation archives the preceding B05 reader state and the B06 reader state in the checks directory, then tests readback through those archives. To reproduce after later source changes, extract the matching archive into a new temporary directory and run its reader against the absolute packet path using the project virtual environment. Prior packets/manifests are not rewritten to bless new code.

## Person 4 handoff (prepared, not sent)

Use the two fixture directories and their expected counts/values as W2 reference inputs. Compare country/cell/day keys, all support counts, nulls and quality reasons exactly; compare numeric sums/features with `1e-9` absolute and relative tolerance. Deduplicate at event/document grain for severity and region/day/document grain for tone. Compare real raw pilot features only on the same source release, cutoff and partial coverage. Consumer review is required before mapping this additive draft to the older `region_features.schema.json` publication proposal. Person 4 acceptance, P02 freeze and a durable shared downstream release remain pending. No teammate message, commit, push or PR has been made.
