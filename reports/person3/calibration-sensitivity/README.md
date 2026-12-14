# Global Risk Radar — Person 3 historical calibration sensitivity and dashboard handoff

## Scope and guardrails
Primary experiment: full Core (V, S, T, P), 300 valid prior asset exposure days, original frozen methodology. The 180, 120, 90 and 60-day settings are exploratory alternatives, not adopted thresholds. We repeated this sensitivity over all seven frozen C08 recipes (35 configurations). No model training, source eligibility, geography, asset cohort, traffic labels, event-count cell-rank history minimum, or production serving pointer changed. All rows are retrospective, not historical as-published vintages. Formal alerts remain disabled.

The 48 selected assets span 17,568 possible asset-days during 2024 UTC. There are 41 independently labeled disruptions in that period. Daily exposure exports include the history from 2022-06-28 through 2024-12-31, inclusive, to reproduce prior-only thresholds and earlier matched alerts. The evaluation range is 2024-01-01 through 2025-01-01 exclusive; traffic follow-up runs through 2025-02-01 exclusive. This release contains the fixed cohort, not the five extra descriptive case assets in the December 13 handoff.

## Method
For each asset and model, compute nearest-rank P98 from valid prior exposures within [d-365, d), excluding d itself. Require at least the selected number of valid days. Preserve the two observed cells and 20% mapped-weight gate; no fill of missing scores. Eligible asset-day = valid current exposure + calibrated threshold + independently eligible traffic label. A threshold may exist without current exposure. Threshold units are model-specific: Core and component ablations are 0–100 scores, Count Rank is weighted 0–100 empirical rank, Neighborhood Count is an unweighted raw observed-cell event-count sum (not a probability or normalized score). Count Rank's original cell-level 300-day requirement is unchanged; sensitivity affects only the asset-level threshold.

A strict score > threshold crossing starts a reference episode; known-start and two valid below/equal close rules are unchanged. The availability proxy is next-day 00:15 UTC, subject to source availability. Eligible traffic episodes require full 30-day prior feature support for that publication schedule; left-censored episodes excluded. Match earliest unused known-start alert 1–30 calendar days before onset, never reuse an alert. Same-day hits are concurrent, not predictions. Unmatched alerts are evaluable only with known-start and full eligible traffic follow-up; alerts near unevaluable disruptions are censored. Count alert episodes by availability in 2024; disruption recall may match a preperiod alert. No actual live score publication or end-to-end alert performance is claimed.

## Results
| Model | Min prior days | Eligible assets | Eligible asset-days | Threshold days | Reference alerts | Evaluable alerts | Censored alerts | Evaluable disruptions | Matches | Unmatched | Median lead days |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| core | 300 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A |
| core | 180 | 1 | 74 | 163 | 4 | 4 | 0 | 0 | 0 | 4 | N/A |
| core | 120 | 1 | 134 | 230 | 4 | 4 | 0 | 0 | 0 | 4 | N/A |
| core | 90 | 1 | 164 | 275 | 5 | 5 | 0 | 0 | 0 | 5 | N/A |
| core | 60 | 1 | 194 | 305 | 5 | 5 | 0 | 0 | 0 | 5 | N/A |
| drop_V | 300 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A |
| drop_V | 180 | 1 | 74 | 163 | 4 | 4 | 0 | 0 | 0 | 4 | N/A |
| drop_V | 120 | 1 | 134 | 230 | 4 | 4 | 0 | 0 | 0 | 4 | N/A |
| drop_V | 90 | 1 | 164 | 275 | 5 | 5 | 0 | 0 | 0 | 5 | N/A |
| drop_V | 60 | 1 | 194 | 305 | 5 | 5 | 0 | 0 | 0 | 5 | N/A |
| drop_S | 300 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A |
| drop_S | 180 | 1 | 74 | 163 | 3 | 3 | 0 | 0 | 0 | 3 | N/A |
| drop_S | 120 | 1 | 134 | 230 | 4 | 4 | 0 | 0 | 0 | 4 | N/A |
| drop_S | 90 | 1 | 164 | 275 | 5 | 5 | 0 | 0 | 0 | 5 | N/A |
| drop_S | 60 | 1 | 194 | 305 | 5 | 5 | 0 | 0 | 0 | 5 | N/A |
| drop_T | 300 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | N/A |
| drop_T | 180 | 1 | 74 | 163 | 2 | 2 | 0 | 0 | 0 | 2 | N/A |
| drop_T | 120 | 1 | 134 | 230 | 2 | 2 | 0 | 0 | 0 | 2 | N/A |
| drop_T | 90 | 1 | 164 | 275 | 3 | 3 | 0 | 0 | 0 | 3 | N/A |
| drop_T | 60 | 1 | 194 | 305 | 3 | 3 | 0 | 0 | 0 | 3 | N/A |
| drop_P | 300 | 1 | 354 | 366 | 7 | 6 | 1 | 0 | 0 | 6 | N/A |
| drop_P | 180 | 2 | 355 | 511 | 7 | 6 | 1 | 0 | 0 | 6 | N/A |
| drop_P | 120 | 2 | 360 | 591 | 7 | 6 | 1 | 0 | 0 | 6 | N/A |
| drop_P | 90 | 2 | 360 | 624 | 7 | 6 | 1 | 0 | 0 | 6 | N/A |
| drop_P | 60 | 2 | 360 | 655 | 7 | 6 | 1 | 0 | 0 | 6 | N/A |
| count_rank | 300 | 2 | 461 | 506 | 5 | 4 | 1 | 0 | 0 | 4 | N/A |
| count_rank | 180 | 4 | 824 | 995 | 7 | 5 | 2 | 0 | 0 | 5 | N/A |
| count_rank | 120 | 4 | 958 | 1154 | 9 | 7 | 2 | 0 | 0 | 7 | N/A |
| count_rank | 90 | 4 | 1018 | 1228 | 9 | 7 | 2 | 0 | 0 | 7 | N/A |
| count_rank | 60 | 4 | 1078 | 1301 | 10 | 8 | 2 | 0 | 0 | 8 | N/A |
| neighborhood_count | 300 | 11 | 3684 | 3941 | 25 | 21 | 4 | 1 | 1 | 21 | 14 |
| neighborhood_count | 180 | 13 | 3947 | 4399 | 29 | 22 | 7 | 1 | 1 | 22 | 14 |
| neighborhood_count | 120 | 13 | 4110 | 4718 | 34 | 24 | 10 | 1 | 1 | 24 | 14 |
| neighborhood_count | 90 | 14 | 4230 | 5124 | 35 | 24 | 11 | 1 | 1 | 24 | 14 |
| neighborhood_count | 60 | 16 | 4329 | 5653 | 37 | 24 | 13 | 1 | 1 | 24 | 14 |

Core has 218 supported exposure days and one supported asset (Singapore) under all settings; 60 days yields 194 joint days (1.10% of all 17,568), five unmatched evaluable reference alerts, and no evaluable disruptions. No Core recall or lead-time estimate is possible. Since original Core has zero joint days there is no valid paired accuracy comparison to original. Decreased history is not evidence of improved prediction. The single Neighborhood Count match occurred for the 2024-01-02 onset with reference alert available 2023-12-19 (14 days early), unchanged under every setting. It is excluded from the 2024 alert denominator and therefore can coexist with 100% unmatched evaluable 2024 alerts. Do not generalize from one disruption, rank models on unequal eligibility, or claim improved accuracy. Censored alerts are not counted as unmatched. Null estimates are not zeros. See coverage.csv for all counts, coverage percentages, min/max lead; metrics.jsonl includes recall, unmatched alert fraction, lead quartiles, and episode rate with denominators.

## Dashboard handoff
The private handoff ZIP is not part of this pull request; request it through the approved team channel. Extract it into a private directory. Start with dashboard/catalog.json. Thirty-five separate model/setting directories exist; each has 44,064 daily exposure rows and 44,064 threshold rows (1,542,240 rows of each type in total). Load only the chosen partition, not all JSONL files into memory. The archive is compact, but expanded JSONL data are approximately 1.4 GB. Example:
```python
from grr.validation.sensitivity_dashboard_loader import load_config
data = load_config("dashboard", "drop_P", 300)
# data["exposure"], data["thresholds"], data["reference_alerts"],
# data["matched_preperiod_alerts"], data["matches"], data["episode_eligibility"],
# data["metrics"], data["summary"], data["manifest"]
# Optional: pandas.DataFrame(data["exposure"])
```
Default to core/prior_300. The drop_P, count_rank and neighborhood_count directories (plus drop_V/S/T) contain prior_300, prior_180, prior_120, prior_90, prior_60.

Every partition includes:
- exposure.jsonl: previous handoff-style asset_id/day, score, threshold, coverage, observed_cells, mapped_cells/weight, score/threshold eligibility, reference_only, formal_alerts_enabled. All rows belong to the fixed cohort (primary=true); primary_experiment identifies only Core/300. Observed weight is derived from coverage times mapped weight. Per-cell contributors were not retained in frozen C08 and are not supplied. Do not fabricate contributors.
- thresholds.jsonl: same daily key, actual numeric P98 or null, threshold_valid_days, status, quantile, window and model/setting.
- reference_alerts.jsonl: 2024 reference episodes with match state, known-start, feature day, publication proxy and closure.
- matched_preperiod_alerts.jsonl: earlier matched episodes required to join matches, explicitly outside the 2024 alert denominator.
- matches.jsonl: matched disruption onset, episode ID, lead_days and alert_available_at. Empty files are intentional when no rows.
- episode_eligibility.jsonl: every 2024 independent cohort disruption and its lead support.
- metrics.jsonl, summary.json, manifest.json: denominators, configuration summary, row counts, file hashes and provenance.

Join daily tables on asset_id + day within a partition (include variant + min_prior_days across partitions); join alert tables on asset_id + episode_id within a partition; union reference_alerts and matched_preperiod_alerts before joining matches. Join traffic history and labels from the already-shared December 13 handoff on asset_id + day, and disruption data on asset_id + onset. Use existing asset registry and H3 mappings; included asset_lookup.csv provides names. Display null score/threshold as unavailable and empty alert files as no records, never zero risk. Do not put Neighborhood Count on a 0–100 score axis or use any of these files to enable formal alerts.

The exports use the documented previous handoff convention and a standalone loader. The current dashboard implementation could not be retrieved at dashboard/validation_handoff.py from the upstream main branch (404), so no claim is made that its unmodified current loader accepts these new partitions. Point the dashboard to a selected partition or use the provided loader/adapter. Existing dashboard and GitHub files have not been changed. Private team handoff only; upstream raw PortWatch records, raw H3 score files and credentials are not included.

## Reproduction
From the original workspace, use the existing Person 3 repository and the frozen C08 source inputs (not redistributed). Use the checked-in modules below; the original config remains unchanged. The example paths refer to the private run workspace; substitute your authorized paths.
```sh
PYTHONPATH=src python -m grr.validation.evaluate_sensitivity \
  --daily comparisons/results_final/asset_daily.jsonl.gz \
  --evidence actual_run/input/evidence \
  --original comparisons/results_final/summary.json \
  --output sensitivity_v2/reproduced
PYTHONPATH=src python -m grr.validation.export_sensitivity_dashboard \
  --daily comparisons/results_final/asset_daily.jsonl.gz \
  --evidence actual_run/input/evidence \
  --results sensitivity_v2/reproduced \
  --output sensitivity_v2/dashboard_reproduced --all-configs
PYTHONPATH=src python -m unittest discover -s tests/person3 -p test_sensitivity.py -v
PYTHONPATH=src python -m grr.validation.verify_sensitivity_dashboard sensitivity_v2/dashboard_reproduced
```
Original 300-day run reproduced all 308,448 C08 daily thresholds exactly and all original aggregate counts for each of the seven variants. Separately verified all 44,064 selected-cohort Core/300 daily records against the original core handoff on score, threshold, valid day count, exposure eligibility, observed cells, mapped coverage and traffic-label eligibility (floating differences below 1e-12 allowed). Four calibration tests passed including 60-day boundary, prior-only future injection, null days and expiration. Dashboard verification reads all partitions, checks file hashes, unique daily keys, exposure/threshold joins, alert match joins, and aggregate counts.

## H3 compatibility
Person 2 H3 Python 4.5.1 / C 4.5.0 and Person 3 Python 4.3.1 / C 4.3.0 reproduced all 2,333 frozen asset-cell pairs for 53 assets, with zero added or missing pairs. All 382 historical score IDs are valid resolution-4 cells. Asset centroid IDs and seven coordinate fixtures agree. Maximum distance and weight changes are 4.86e-12 km and 4.01e-14 respectively. This verifies observed grid key compatibility, not upstream geographic completeness or ActionGeo eligibility. See h3-compatibility.json. To reproduce, run grr.validation.check_sensitivity_h3 separately in both pinned H3 environments using authorized assets, mappings and scores; compare centroid and fixture IDs from both outputs. Individual mapped IDs and native scores are excluded from this PR.

Only small aggregate results and verification logs are committed. The original private output manifest also pins restricted files kept outside Git; their presence in the manifest is not a claim that they are included here.
