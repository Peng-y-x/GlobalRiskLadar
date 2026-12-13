# B08 risk scores and daily thresholds

The bounded local reference implementation and golden checks are verified. Methodology/GKG freeze, real historical data, Spark parity and teammate acceptance remain pending. All rows retain `alerts_enabled=false`. The score is a relative anomaly index, not a disruption probability; 50 means its required standardized components average to zero.

## Score and drivers

Core requires V/S/T/P; the separate GKG variant requires V/S/T/P/G. The pre-sigmoid value is the mean of **all** required standardized components. Each driver contributes `z / required_component_count` to u. Missing any required component leaves u and score null; known driver contributions remain visible at the fixed denominator rather than being reweighted. Drivers retain baseline IDs, raw values, valid/required baseline days, support eligibility and source quality reasons. Rows also retain event/document/component support counts, an ordered component mask, missing-component names, model/policy/source version IDs and cutoff.

The implementation evaluates `100/(1+exp(-u))` for nonnegative u and `100*exp(u)/(1+exp(u))` for negative u, preventing overflow. Extreme finite values are tested, including saturated 0/100 results and large cancelling contributions. Four zero core values give score 50. Core and GKG driver counts/models/history partitions remain separate. Real GKG scoring is suppressed pending actual theme approval; fixture-only G values do not approve the real taxonomy or a GKG alert threshold.

## Threshold and crossing

Each threshold uses valid daily scores in calendar `[d-365,d)`, excluding every version on the current date. Missing dates remain absent. The partition is region kind/ID, variant, model, daily grain and policy version. The latest historical score version known by the current feature's conservative knowledge cutoff is selected for each day; a latest null version is excluded without falling back to an older valid score. Versions learned later cannot enter an earlier result.

At least 300 valid prior scores are required (a draft P02 default). On n eligible scores, sort ascending and select the 1-based order statistic `ceil(0.98*n)`, computed with exact integer arithmetic. With n=300 this is rank 294; with n=320 it is rank 314. A score can be available while its threshold is null. `reference_crossing` is true only when both exist and score is strictly greater than threshold; equality is false; either missing makes crossing null. Numeric reference crossings never enable formal alerts in this draft. Asset thresholds remain Person 3 C05's responsibility.

## Clocks, versions and input verification

Inputs are verified B07 reference packets. The runner uses their preserved producer code archive for separate-process readback, then joins baseline source IDs to B07 observation support. Components are grouped by the same feature/version and knowledge cutoff; different versions are never assembled into a complete score. All inputs must use one data mode and baseline policy. Exact replays collapse without changing analytical IDs; conflicting component/support content is rejected.

The inherited B06/B07 `as_of_cutoff` is a conservative reference knowledge bound, **not a measured publication or historical first-seen timestamp**. The implementation does not invent release publication metadata or claim as-published availability. B11 will handle full repair/vintage publication behavior. After choosing source versions, thresholds use only earlier dates and versions known by that target. Global query cutoffs, model/policy hashes and selected raw score IDs/dates are explicit.

## Typed reference outputs

`b08_risk_snapshot.schema.json` defines the source envelope and complete score rows. Support/history/rank counts are integers. IDs and region keys are strings in country/cell namespaces. u, score and threshold are nullable finite numbers; score and threshold lie in [0,100]. Crossing is nullable Boolean; component drivers have nullable z/contribution and baseline references. Score and threshold status/reasons are separate. `raw_score_id` identifies the source-driven score before threshold calibration; `score_id` identifies the complete row including selected threshold history. The snapshot ID excludes operational input replay counts.

This is an additive private reference, distinct from the older `risk_scores.schema.json` production proposal. No existing schema or immutable prior packet was silently reinterpreted. The CLI bounds input to 10,000 baseline observations and query intervals to 31 UTC days, retaining the supplied older score history. It accepts repeated `--baseline-packet` arguments from one producer state and a matching archive. A separate synthetic JSONL mode rejects real/replay labels. New output directories are required; overwrite is refused.

## Observed real output

The parent is B07 snapshot `e20eaaedbb23e738ab15e68bdefbf1d961dea33a0554fae5ea9d14f218e39af1`, 265 baseline rows for 53 region/day features. It ultimately derives from `gdelt-20261128T2300Z-v1`, Bronze Delta 0; the only real source coverage is November 28, 2026, 23:00-23:15 UTC. The query is the November 28 UTC day with cutoff November 29 00:00 UTC, matching earlier frozen stages.

B08 produces **106 rows: 53 core and 53 GKG**. Numeric scores, numeric thresholds and crossings are all zero in count because required standardized history is unavailable. Their fields remain null with component-level reasons and `insufficient_threshold_history`; pending GKG approval is explicit. No real historical scores, thresholds or alerts have been manufactured.

## Golden fixture and independent audit

`tests/fixtures/b08/history.jsonl.gz` contains directly synthesized B07-shaped standardized-component histories, not real data or claims of an actual B07 history execution. GB and US each have 320 prior valid dates. Four current country scenarios yield eight core/GKG rows:

| Country | Core score | Core threshold | Reference crossing |
|---|---:|---:|---|
| GB: all current z=4 | 98.20137900379085 | 50 | true |
| US: all current z=0 | 50 | 50 | false |
| FR: all z=0, no history | 50 | null | null |
| DE: missing P | null | null | null |

GKG uses its own extra G component and separate history. Across all eight rows: six numeric scores, four numeric thresholds and two reference crossings; alerts remain false. Full, readable synthetic rows are saved in `docs/parsing-scoring/examples/b08_score_rows.json`, with drivers/support/source IDs and explicit fixture metadata. This is the early review interface for Person 3 and the driver reference for Person 4, prepared without sending any message.

A separate 60-digit Decimal calculation matched every fixture score/u/threshold, exact threshold count/rank, driver contribution, null and strict crossing. Maximum numeric absolute difference was `1.4210854715202004e-14`, below `1e-9` absolute/relative tolerance. The 23 B08 tests cover overflow/monotonicity, score 50, missing components, 299/300 valid days, exact quantile ranks, threshold equality, identical-day leakage, calendar gaps/bounds, distinct variants/regions, source versions, later corrections, future/replay invariance, golden examples and readback tampering.

## Reproduce in PowerShell

```powershell
& .\.venv\Scripts\python.exe -m unittest discover -s tests -v
& .\.venv\Scripts\python.exe scripts/build_risk_scores.py --baseline-packet artifacts/b07/pilot-20261207 --baseline-code-archive artifacts/b07/checks-20261207/b07-code.zip --output artifacts/b08/new-real-reference --start 2026-11-28T00:00:00Z --end 2026-11-29T00:00:00Z --cutoff 2026-11-29T00:00:00Z
& .\.venv\Scripts\python.exe scripts/build_risk_scores.py --fixture-jsonl tests/fixtures/b08/history.jsonl.gz --output artifacts/b08/new-golden-reference --start 2026-11-28T00:00:00Z --end 2026-11-29T00:00:00Z --cutoff 2026-11-29T00:15:00Z
& .\.venv\Scripts\python.exe scripts/build_risk_scores.py --verify artifacts/b08/new-real-reference
& .\.venv\Scripts\python.exe scripts/build_risk_scores.py --verify artifacts/b08/new-golden-reference
& .\.venv\Scripts\python.exe scripts/audit_risk_fixture.py artifacts/b08/new-golden-reference
```

Saved packets are `artifacts/b08/pilot-20261208/` and `fixture-20261208/`. Full receipts, commands, versions/hashes, test logs and prior-manifest preservation are recorded in `B08_ACCEPTANCE.json` and `artifacts/b08/checks-20261208/`. The matching B08 reader code is archived there and independently tested after extraction. After later source changes, use that archived reader against an absolute packet path with the project virtual environment. The prior B07 archive remains available and its packet is rechecked. No commit/push/PR, B08 Dataproc run or formal publication is claimed.

## Remaining acceptance

Review the scoring/support/knowledge/threshold policies with the method owners and Person 3 before formal evaluation; freeze actual GKG themes and separately establish GKG calibration eligibility. Acquire verified complete historical daily data. Person 3/4 consumer acceptance and B09 native Spark parity/publication remain pending. No asset threshold or operational alert policy is implemented here. The original private real releases and earlier reference results remain intact.
