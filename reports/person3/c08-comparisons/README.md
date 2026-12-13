# C08 comparison result — Person 3 (13 Dec 2026 UTC)

**Provisional retrospective reference, not formal model acceptance.** Uses the same frozen 48-asset cohort and independent traffic labels as the core run. Authorized Person 2 historical export (core baseline, persistence, monthly daily features) was filtered to the 1,770 mapped unique H3 cells on NYU Dataproc. Export counts: 364,476 V/S/T component rows, 121,492 P rows and 121,492 feature rows; 1,001 distinct feature cells. Every feature key joins to exactly four components with matching observation ID and known cutoff. No duplicate keys. Rebuilt all 7,791 overlapping core numerical cell/day keys; max score difference 2.842170943040401e-14, within 1e-9. Reused native core scores for the reference comparison.

Recipes are in configs/validation/c08-comparisons-v1.json. Core and four leave-one-out variants use the arithmetic mean of available required standardized signals followed by 100 * sigmoid; every required signal must be present. Drop-V still contains indirect volume information via P. Count-rank uses empirical prior within-cell count rank, ties inclusive, with proposed 365-day / 300 valid-day history (same pre-existing baseline reference). Neighborhood count is distinct: unweighted sum of observed raw mapped-cell event counts, with same support gate, no correction for changing observed cells. Complete source days only; unknown rows never zero. All variants have independent prior 365-day P98 thresholds with 300 eligible prior asset-days, strict crossing, two-cell/20% mapped-weight gate, identical retrospective next-day availability and frozen 30-day lead matching.

## 2024 results (individual eligibility)

| Variant | Supported exposure days | Joint score/threshold/traffic days | Evaluable disruptions | Matched disruptions | Evaluable 2024-start alerts |
|---|---:|---:|---:|---:|---:|
| Core | 218 | 0 | 0 | 0 | 0 |
| Drop V | 218 | 0 | 0 | 0 | 0 |
| Drop S | 218 | 0 | 0 | 0 | 0 |
| Drop T | 218 | 0 | 0 | 0 | 0 |
| Drop P | 360 | 354 | 0 | 0 | 6 |
| Count rank | 1,176 | 461 | 0 | 0 | 4 |
| Neighborhood count | 4,681 | 3,684 | 1 | 1 | 21 |

Common eligible asset-days across the variants: **0**, because the core has no eligible threshold. Thus no defensible matched comparison of warning performance, or paired uncertainty interval/bootstrap. Individual coverage differences are real. Drop-P has 6/6 unmatched evaluable 2024-start reference alerts (1 censored); count-rank 4/4 (1 censored); neighborhood count 21/21 (4 censored). The last variant matches one independently labeled episode using a reference alert available in **December 2023**, 14 days before onset; that prior-year alert is intentionally not in the 2024-start alert denominator. Recall 1/1 is descriptive, not evidence of superiority. Lead median/IQR 14/14/14 days with n=1, no reliable interval. Formal alerts disabled. Source knowledge dates are retrospective proxies, not verified as-published times. No GKG score release; GKG comparison remains not estimable. The remaining variants and thresholds are exploratory proposed recipes, not team-approved.

All 15 tests passed. The future-injection check preserved earlier Singapore exposure/threshold rows in all seven recipes and count ranks in 30 cells, with injected July 2, 2024 observations; reference-only, not an as-published guarantee. Input and output hashes are recorded in manifest.json. Private source files and individual scores/alert rows are not published in Git. Full output available in the private handoff archive.

## Run
    PYTHONPATH=src python -m grr.validation.evaluate_comparisons --input /path/comparison-export --core-scores /path/person3_scores.jsonl.gz --evidence /path/prior-frozen-evidence --output /path/new-output

## Pending
C08 numerical core/ablation/count baseline comparisons executed at the available support; no valid common performance denominator and GKG unavailable. Freeze method/geometry and count recipe with Person 2; review scientific acceptance (I02), scope and final report, traceability (I05) with team. C10 optional; not used to tune coverage.
