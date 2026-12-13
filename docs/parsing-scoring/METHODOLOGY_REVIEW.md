# Methodology draft and decisions for review

Updated December 8, 2026. The parser, daily scoring, native Spark pilot and bounded intraday/repair fixtures are implemented. Approval to implement and test is not scientific sign-off, a completed P02 freeze, or completed P04 peer acceptance. Synthetic numeric scores are correctness fixtures; real short-history outputs remain explicitly insufficient-history. See [current review readiness](PUSH_READINESS.md) and the [checklist](CHECKLIST.md) for current evidence and remaining owner actions.

## Review artifacts

- [Proposed configuration](../../configs/model/methodology.v1.proposed.json)
- [Canonical configuration digest](../../configs/model/methodology.v1.proposed.sha256)
- [Draft contracts and examples](../../contracts/parsing-scoring/README.md)

The configuration follows the supplied December 1 handbook and current local upstream Bronze implementation. It does not claim that handbook defaults have been agreed by the team. The original proposal has not been reconciled line by line; its method-change audit is still pending.

## Proposed method in plain language

1. Parse the source bytes without losing empty fields or identifiers. Retain raw provenance, occurrence time, source timestamp, and Bronze release-slot time separately.
2. Choose observations using only information available at the cutoff. The draft proposes the later of the source timestamp and Bronze release slot for availability, with a latest-eligible observation selection and stable record-ID tie-break. These are review decisions, not established facts about historical first observation.
3. Compute country/cell daily conflict proportion, document-weighted negative Goldstein severity, and negative mean document tone. Do not count the same article repeatedly in one analytical denominator.
4. Standardize daily signals against prior 90-calendar-day histories. Count daily volume anomalies strictly above 2 over seven valid days, then standardize that persistence count against its own prior history.
5. Average V/S/T/P and apply `100 * sigmoid(mean_z)`. Add G only for the separately identified GKG variant. Missing required components suppress the score. Score 50 means a zero average anomaly, not a 50% disruption probability.
6. For daily region crossings, use the exact empirical 98th percentile of prior eligible scores over [d-365,d), with a strict crossing. A score can exist when threshold history is insufficient.
7. Keep intraday rolling windows provisional unless separately calibrated. Keep restated late-data results distinct from original as-published releases.

## Decisions requiring owner review

| Decision | Draft / open point | Review owners |
| --- | --- | --- |
| Source clock and cutoff | Max(source timestamp, Bronze slot); source-time replay; no claim of historical first-seen accuracy | Scoring + ingestion + validation |
| Document identity/version | Collection + exact source identifier; latest eligible observation; deterministic record-ID tie-break and tone resolution | Scoring + ingestion |
| Source field mapping | B01 layouts and B05 nested parsing verified with fixtures and the frozen release; team semantic review remains pending | Scoring |
| Country mapping | Pinned B03 source crosswalk to ISO alpha-2 and exception report implemented; disputed-code review remains pending | Scoring + Person 3 |
| H3 | Resolution 4; H3 Python 4.5.1 / C 4.5.0 pinned and tested; Person 3 agreement pending | Scoring + Person 3 |
| Support | Proposed country 20 events / 10 docs; cell 5 / 3; GKG 3 articles; per-component application | Scoring + Person 3 |
| Baselines | Proposed 60 valid prior days; sample SD; zero-SD equality absolute tolerance 1e-12 | Scoring + Person 3 |
| Daily threshold | Exact nearest-rank 0.98 quantile, 300 valid prior scores, separate variants | Scoring + Person 3 |
| GKG themes | No approved IDs/dictionary hash yet; GKG theme scoring remains disabled | Scoring + Person 3 |
| Publication/labels | Proposed next-day 00:15 UTC retrospective schedule; traffic units, cohort, recovery, matching, and censoring need joint freeze | Scoring + Person 3 + serving |
| Comparisons | Leave-one-out/count-only recipes and shared eligible sets still to freeze | Scoring + Person 3 |
| History budget | 2020 warm-up / 2022-2024 evaluation are planned scope, not verified bulk coverage | Scoring + ingestion + team |
| Numeric parity | Proposed absolute and relative tolerance 1e-9; exact keys/counts/null reasons | Scoring + Person 4 |
| Consumer contracts | Exposure/labels/serving/benchmark schemas remain with their producers | Persons 1, 3, 4 + scoring |

Person 3's proposed traffic rules and exposure defaults appear under `validation_coordination_proposals` only for coordination. They are not implemented here and are not owned by the scoring component.

## Configuration hash

Hash the entire JSON value, including draft/review metadata, with SHA-256 after canonical serialization using sorted keys, compact separators, UTF-8, no ASCII escaping, and no NaN/Infinity. Do not include the hash inside the JSON being hashed. The adjacent `.sha256` file stores this canonical-value digest, **not** the hash of the indented JSON file bytes. Any review or parameter change creates a new digest. Preserve the old digest in earlier evidence.

## Evidence and limitations

The existing Bronze independent read passed for `gdelt-20261128T2300Z-v1`, Delta version 0, with 236 Events / 906 Mentions / 424 GKG. This confirms source consumption, not Silver correctness or a score result. First-row widths are 61 / 16 / 27. Original payload hashes include the record terminator; typed parsing must not rewrite the stored Bronze bytes.

The November sample and available bounded March history do not supply the required historical warm-up for the planned formal evaluation. Any later real short-history scoring should expose null/insufficient-history statuses. Synthetic warm-up can test arithmetic only and must never be reported as real validation coverage.

## Stage 2 validation and next steps

The authoring check should parse strict JSON, recompute the canonical config digest, validate the nine JSON Schema definitions, validate both synthetic score examples, and reject deliberate invalid status/type/score variants. It does not establish source-codebook mapping, unique dataset keys, cross-row count reconciliation, chronology, formulas, production compatibility, or team sign-off.

Before P02 is complete: resolve decisions, audit proposal changes, obtain both method-owner sign-offs, freeze the reviewed configuration, record its commit/hash, and set a pre-outcome checkpoint. Before P04 is complete: build remaining edge-case fixtures and have consumer owners verify the contract release.

Stage 3 local B01 implementation and tests are complete; see PARSER.md and B01_ACCEPTANCE.json. Delta/Silver integration, native Spark scoring, intraday and B11 work were subsequently authorized; current evidence supersedes the original stage ordering. Unresolved scoring defaults remain unapproved. Stage 3 itself did not publish Git changes. Later authorized stages installed project-local dependencies and ran owner-private NYU jobs. Git publication still requires final review approval.
