# Global Risk Radar — Person 3 validation report (draft)
**Abhishek Muhuri | December 12, 2026 | Real traffic evidence; risk validation pending**

## Executive question

Can independently observed maritime traffic establish disruptions for evaluating GDELT-derived risk alerts? Yes: the frozen retrospective IMF PortWatch traffic snapshot supports an independent set of candidate outcomes. Whether the alert model predicts these outcomes is **not yet estimable**; no reviewed Person 2 score release was supplied. The 41 detected episodes are traffic-defined outcomes, not 41 accurate predictions or 41 confirmed external incidents.

## Data, scope and completeness

IMF PortWatch / UN Global Platform daily port calls and chokepoint transit counts were retrieved from the official ArcGIS layers. They are distinct quantities. The dry run [2024-03-25, 2024-03-27) had 4,142 port and 56 chokepoint rows (4,198 total), matching source counts and object IDs. It had 1,906 true zero observations and no provider nulls. March 27 had count-only verification; its archived Bronze v1 first hour is a separate parser check. The team's later formal Bronze release supersedes that pilot: 2024 has 366 released dates, of which 364 have complete paired slots. July 3 and September 1 are partial. Warm-up excludes Nov 10–11 2022 and Mar 23 2023. Formal release covers 452,939,604 Bronze rows including warm-up, evaluation and Baltimore GKG, per Person 1 evidence; no independent P3 HDFS read here.

The historical snapshot covers [2019-01-01, 2025-02-01) for 53 requested assets (48 selected, 5 additional case assets): 117,819 rows, no omitted UTC dates or null values for those assets, 2,483 reported zeros. This is a complete **selected-asset** snapshot, not all 2,099 assets over six years. Object ID reconciliation and revision guard passed; 106 overlapping pilot keys and raw values agreed. All 53 2021 means and valid-day counts agreed with the server aggregate. Historical provider data are a current revised retrospective snapshot; no point-in-time historical traffic revision guarantee.

## Cohort and method

The registry has 2,071 ports and 28 chokepoints. All 2,099 had eligible 2021 aggregates under proposed 330-day and coordinate criteria. Include all 28 and rank top 20 ports by 2021 mean calls (stable-ID tie break). Freeze before risk outcomes. Mapping: H3 resolution 4, exact great-circle distance to centers within 150 km, weight exp(-distance/50); 2,129 asset/cell pairs. Source geometry WGS84. P02 sign-off pending. For each asset-day compute seven-day trailing mean q7, previous 90-day raw median b90, and corresponding prior-year seven-day mean. All required observations must be known and reference values positive. q7 must be strictly below 70% of b90 and below yoy7 on three consecutive dates; onset first, confirmation third; seven valid nonqualifying dates close. Nulls are unknown. Feb 29 maps to Feb 28.

Proposed exposure requires at least two cells and 20% mapped weight; weighted observed-cell mean, with prior-only nearest-rank 98th percentile over previous 365 days (300 minimum). Strict crossing, availability no earlier than next-day 00:15 UTC or source availability; deduplicate alerts and one-to-one match earliest eligible alert within [onset-30d,onset). Same-day is concurrent. Right-censor incomplete follow-up. No real score release, so these are implemented reference methods tested on synthetic fixtures only.

## Independent 2024 outcomes

| Measure | Count |
|---|---:|
| Cohort asset-days (48 × 366) | 17,568 |
| Traffic-eligible asset-days | 17,219 (98.0%) |
| Ineligible (nonpositive reference/required coverage) | 349 |
| Traffic-defined episodes with 2024 onset | 41 |
| Port / chokepoint episodes | 21 / 20 |
| Right-censored recovery | 1 |
| Score-eligible disruptions | Not estimable |

These are label counts, not validation metrics. Real warning recall, unmatched-alert fraction, lead time, count-only baseline and ablation comparisons are not estimable without compatible scores and review.

## Descriptive case packets (not used to select cohort)

| Case | Observed conclusion under fixed rule |
|---|---|
| Black Sea, Feb–Mar 2022 | Odessa onset Feb 26, confirmation Feb 28; Bosporus onset Mar 10, confirmation Mar 12; Novorossiysk did not trigger. Core unavailable for this formal window. |
| Red Sea / Bab el-Mandeb, Nov 2023–Feb 2024 | Onset Jan 1, confirmation Jan 3, 34.1% decline relative to b90 on onset. |
| Baltimore, Mar–Apr 2024 | Onset Mar 28, confirmation Mar 30, 42.9% decline; no risk score/threshold overlay. |
| US East/Gulf Coast, Sep 15–Oct 14 2024 | Savannah onset Oct 1, confirmation Oct 3; Houston did not qualify. A miss is retained rather than altering smoothing. |

Dates are algorithmic traffic-label onset/confirmation, not independently verified incident start times. See cases/*.csv, *.png and *.json for input window, exact counts and caveats. Four- vs five-signal score comparison unavailable.

## Reproducibility and next decision

Run the reference pipeline as documented in PERSON3_README.md. Twelve local tests cover label, missingness, H3 brute-force, exposure, prior data only, count baseline, strict alert crossing/30-day matching, one-to-one matching and censoring. The fixture's one matched disruption and 11-day lead exercise correctness only. It is not evidence of actual predictive skill.

Person 2 must supply compatible daily cell scores, versions, as-published availability/cutoffs, historical warm-up and variants. Person 4 supplies measured performance, demo and dashboard evidence. Team signs off on cohort/threshold defaults, source coverage and report language; final metrics/lead time remain pending. No causal claims or benchmark extrapolation.
