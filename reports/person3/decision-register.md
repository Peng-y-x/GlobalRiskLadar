# P01 — scope and decision register (12 Dec 2026)

The assignment plan specifies Person 3 ownership; this record is a draft, not an assertion of team approval. P1 owns ingestion/recovery, P2 parsing/scoring, P3 (Abhishek Muhuri) PortWatch/validation/reporting, P4 dashboard/benchmarks. Six previously verified ingestion tickets retain Person 1 credit; verify exact ticket IDs with the owner. No teammate's availability, laptop, quota, account permission or presentation slot has been assumed. Original freeze Dec 8 and presentation Dec 9–10 have passed; submission target Dec 16. Confirm final deadline and actual presentation status.

| Decision | Proposed / recorded choice | Owner | Target | Evidence |
|---|---|---|---|---|
| Formal coverage | 2024 evaluation, 552-day planned warmup; 364 complete evaluation days, partial Jul 3/Sep 1; original 2022–24 broader | P1/P2/P3 | Dec 13 | role_a/COVERAGE.md; role_a/formal/closeout/scope.json |
| Dry run | Mar 25–26 UTC, end Mar 27 exclusive; archive-only Mar 27 parser example is separate | P3 | Verified Dec 12 | reports/person3/pilot/manifest.json |
| Cohort | 20 top ports + eligible chokepoints, 330 valid 2021 days; no held-out scores | P2/P3 | Dec 13 | configs/validation/person3-v1.json, cohort manifest |
| Geometry | H3 r4, radius 150 km, exponential 50 km decay | P2/P3 | Dec 13 | mapping tests, asset_cells.jsonl |
| Labels / thresholds | Traffic-only rules and nearest-rank percentile, 300 prior days; UTC schedule | P2/P3 | Dec 13 | contract, config, fixture log |
| Institutional access / budget | HDFS and Kafka owner-managed; validate personal access, quota, retention, PostgreSQL | P1/P2/P4 | Dec 13 | role_a/access-matrix.csv |
| Score and variants release | Need as-published cell/day scores, source cutoff proof and prior history; count-only, leave-one-out variants | P2 | Dec 14 | proposed contract |
| Report / dashboard | Need measured benchmarks and team approval; draft factual traffic evidence only | P4/P3 | Dec 15 | handoff, reports/person3 |
| Git workflow | Local branch off 9b504c2; GitHub connection pull-only; owner reviews patch and opens PR | P4/P3 | Dec 13 | local branch |
| Final audit | Confirm proposal scope changes, contribution credit, cutoff & artifact access | all four owners | Dec 16 | traceability table |
