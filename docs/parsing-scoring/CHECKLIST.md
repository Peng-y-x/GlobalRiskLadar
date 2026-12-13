# Parsing, quality, and scoring checklist

> Current status, December 12: historical processing is complete for 31 core and 9 GKG months. Shared-v2 fresh delivery and two checkpoint cycles passed; current 2026 calibration remains missing. See SHARED_KAFKA_V2.md. See [START_HERE](../../START_HERE.md), [push readiness](PUSH_READINESS.md) and [live recovery](LIVE_RECOVERY.md). Earlier counts and stage descriptions below are dated implementation evidence, not the current task status.



Source: the supplied December 1, 2026 parsing/data-quality/scoring handbook. This checklist records scope, not completion claims. Methodology defaults remain proposals until reviewed with the relevant teammate.



## Verified input prerequisite



- [x] Count public original full TSV files: Events 236, Mentions 906, GKG 424; archive MD5s matched the release manifest.

- [x] Independently consume the shared Bronze release as `hk4469_nyu_edu`: release `gdelt-20261128T2300Z-v1`, Delta version 0, Spark application `application_1788279331828_14424`.

- [x] Observe `CONSUMER_OK` and first-row widths 61 / 16 / 27.

- [x] Reconfirmed the temporary HDFS share for the December 7 integration run; a durable replacement is still needed for future runs.



## Stage 1: project setup



- [x] Clone the upstream repository and create the development branch, now named `parsing-scoring`.

- [x] Add setup instructions, the work checklist, and generated-file exclusions.

- [x] Obtain approval to draft methodology/configuration and schema contracts.



## Stage 2: methodology and contract drafts



- [x] Prepare a proposed configuration with canonical hash and unresolved decision register.

- [x] Prepare nine draft JSON schemas and two explicitly synthetic score examples.

- [x] Validate schema definitions, examples, hash consistency, and invalid-example rejection.

- [ ] Review and freeze methodology with the method owners; P02 is not yet complete.

- [ ] Build remaining fixtures and obtain cross-team consumer acceptance; P04 is not yet complete.

- [x] Obtain user approval for stage 3 parser implementation.



## P02: freeze methodology



- [ ] Review UTC clocks, source availability, occurrence time, cutoffs, geography, and missingness rules.

- [ ] Freeze signals, variants, support requirements, exact quantile convention, and evaluation dates with Person 3.

- [ ] Version/hash the configuration and record review status before outcome comparisons.



## P04: contracts and reference fixtures



- [ ] Define keys, grain, types, units, null reasons, versions, and provenance for owned outputs.

- [ ] Keep the 15 real sample rows intact; add synthetic edge cases and exact expected outputs separately.

- [ ] Cover malformed input, trailing tabs, duplicates, multiple documents/events, future/orphan Mentions, geography, repeated GKG tokens, missing history, threshold ties, and late corrections.

- [ ] Provide directly readable examples to upstream/downstream owners.



## B01: typed parsers



- [x] Pin ordered top-level field schemas against source codebooks; retain identifier precision and leading-zero codes.

- [x] Remove only the source record terminator; preserve blank and trailing fields; decode explicitly.

- [x] Validate widths, types, ranges, finite numbers, and timestamps; retain occurrence time separately.

- [x] Quarantine failures with source identity and reasons; reconcile input = accepted + rejected.

- [x] Test 15 sample records and all 1,566 checksum-verified original archive records locally; all accepted.
- [x] Verify synthetic rejection, integrity failure, preservation, and input reconciliation cases: 26 unit tests.
- [x] Read the shared Delta v0 directly, parse all 1,566 rows, and verify separate-process readback plus laptop JSON Schema validation (stage 4). See DATAPROC_INTEGRATION.md; Silver publication remains pending.



## B02: deduplication and time-aware records



- [x] Preserve source identity, analytical event/document keys, and observation versions.

- [x] Select observations deterministically as of each cutoff and avoid document double-counting.

- [x] Retain and reconcile orphan Mentions without introducing future information.

- [x] Verify order independence, duplicate handling, and future-data injection invariance.



## B03: country and precision normalization



- [x] Pin the country-code crosswalk and report unmapped cases.

- [x] Use action location; retain valid country-only records.

- [x] Permit H3 only for eligible ActionGeo types 3/4 and valid finite WGS84 coordinates.

- [ ] Agree resolution and coordinate conventions with Person 3; keep H3 IDs as strings.



## B04: Silver persistence and quality



- [x] Write typed datasets and quarantine into a private run-specific namespace.

- [x] Record source release/version, parser/config hashes, bounds, counts, and output table versions.

- [x] Reconcile parsing, duplicates, conflicts, orphan Mentions, geography, gaps, and late records.

- [x] Reopen from a separate process and publish a readable immutable release manifest.



## B05: GKG article-region semantics

- [x] Parse themes, locations, offsets and numeric tone independently against the GKG codebook.
- [x] Pin the source dictionary hash and prepare actual theme ID candidates/rationale/exclusions.
- [ ] Obtain owner approval and freeze the actual theme selection before real GKG risk scoring.
- [x] Build distinct versioned article-region associations without a theme/location Cartesian product.
- [x] Check repeated tokens, multiple regions, revised docs, malformed nested fields and numerator <= denominator (19 B05 tests).
- [x] Record real expansion, broad/unmapped coverage and a separate-process readback for all 424 pilot articles.
- [x] Prepare Person 3 region/day coverage and handoff instructions in B05_GKG.md.
- [ ] Obtain Person 3 geography/matched-window acceptance; no teammate message has been sent.

## B06: reference daily features

- [x] Compute conflict proportion, document-weighted negative Goldstein severity and negative distinct document tone per region/UTC availability day.
- [x] Retain sufficient statistics, source/event/document support, cutoff, draft versions and coverage limitations.
- [x] Verify exact handbook volume 0.5 / severity 2 / tone 2 and a separate shared-document tone case.
- [x] Check null denominators, valid zeros, invalid tone/severity, late sources, future/replay invariance and midnight boundaries (21 new B06 tests).
- [x] Read back all 53 real pilot rows and match a separate SQL aggregation audit; keep incomplete-day status explicit.
- [x] Prepare directly readable synthetic cases and reference outputs for Person 4 W2.
- [ ] Obtain P02 methodology/geography freeze and Person 4 DuckDB W2 acceptance; no handoff message has been sent.

## B07: baselines and persistence

- [x] Use calendar [d-90,d), sample SD (ddof=1), valid-day counts and draft P02 component support gates.
- [x] Retain missing dates as absent; exclude incomplete/unsupported values from history.
- [x] Require 60 valid prior days; handle zero variance with fixed 1e-12 absolute equality tolerance.
- [x] Count V > 2 on all seven dates [d-6,d], then standardize raw persistence against its own prior 90-day history.
- [x] Retain input versions/knowledge bounds, valid history dates/IDs, means/SDs/counts, and first supported/standardized dates by region.
- [x] Test boundaries, support, missing dates, future data, later revisions, zero variance and warm-up (23 new B07 tests).
- [x] Verify a separate NumPy calculation on synthetic warm-up; read back all real pilot nulls and coverage diagnostics.
- [ ] Obtain P02 support/knowledge/version policy approval and teammate acceptance.
- [x] Process the supplied frozen historical inventory: 31 core months and 9 GKG months, with independent readback. Source gaps remain explicit; this does not supply current 2026 live calibration.

## B08: core risk and thresholds

- [x] Compute a stable sigmoid from all required V/S/T/P components, adding G for the separate GKG variant.
- [x] Retain fixed-denominator pre-sigmoid drivers, component masks, support counts, model/baseline/policy versions and knowledge cutoffs.
- [x] Require 300 valid prior daily scores in calendar [d-365,d); use exact rank ceil(0.98*n), partitioned by region/model/variant/grain.
- [x] Keep score/threshold availability separate and require strict score > threshold for a reference crossing.
- [x] Verify extremes, zero score drivers -> 50, missing components, 299/300 days, equality, calendar/knowledge boundaries and independent variants (23 new B08 tests).
- [x] Emit synthetic full score rows for missing score, score without threshold, equality and reference crossing; verify an independent Decimal calculation.
- [x] Preserve explicit real insufficient-history outputs and verify archived readback.
- [ ] Obtain methodology/GKG freeze and Person 3/4 consumer acceptance; keep all formal alerts disabled.

## B09: distributed scoring

- [x] Implement native Spark daily features, calendar/version-aware baselines, persistence, core/GKG risk and exact prior-only thresholds; no Python UDF/driver collection in production transforms.
- [x] Compare frozen reference/Spark logical keys, counts, reasons, nulls and floats (1e-9 absolute/relative), including synthetic warm-up and golden thresholds.
- [x] Verify the real pilot remains insufficient-history with null scores and explicit GKG approval limits.
- [x] Write typed date-partitioned region_features/baselines/risk_scores plus matched variant and GKG coverage tables in a private run namespace.
- [x] Gate readiness on a separate Spark consumer, exact file hashes, schemas, keys/counts and an immutable manifest marker.
- [x] Verify the downloaded Parquet copy locally; prepare C05/D05 real/fixture slices, provenance and handoff instructions.
- [x] Record runtime, numerical differences, source/code/config hashes, the fixed constant-history regression and launcher cleanup.
- [ ] Obtain P02/GKG/geography freeze and Person 3/4 contract/account acceptance before canonical publication or formal evaluation.

## B10: intraday scoring and rollover

- [x] Implement bounded [t-24h,t) reference scoring with prior same-UTC-quarter-hour 90-day histories and last-seven-completed-day B07 persistence.
- [x] Publish content-addressed baseline snapshots; choose by region/slot/date and simulated availability cutoff; emit fresh/stale/missing states.
- [x] Verify replay/batch agreement, strict endpoint boundaries, file gaps, midnight rollover, restart, retry and immutable commit collisions.
- [x] Retain provisional core scores, four drivers, support, grain, cutoffs and snapshot versions; keep thresholds/crossings null and alerts disabled.
- [x] Pass 212 local tests (28 new B10 tests); verify all 159 real and 3 synthetic pilot score rows from committed raw-source checkpoints.
- [x] Prepare real/synthetic Person 4 samples, schema, hashes, archived code/config and stage timings.
- [x] Validate the newly shared frozen A09 snapshot, parse all 100 canonical rows, and verify five replay batches/113 scores against batch processing locally and on NYU; fix/test UTF-8 restart behavior (213 total tests).
- [x] Implement and verify isolated live Kafka -> Bronze CDF -> distributed Delta state/native Spark scoring; crash/restart, 120/100 duplicate reconciliation, 113 committed rows, separate Spark/Arrow readers and raw parity passed.
- [x] Connect the Person 2 reader and private parser to the shared broker and verify retained-record processing and checkpoint reuse.
- [x] Verify fresh shared-v2 arrivals through two native checkpoint cycles, complete source-file digests and independent readback.
- [ ] Supply current calibration and obtain peer-account acceptance; two private cycles do not establish continuous production guarantees.
- [ ] Freeze methodology/same-slot calibration and obtain Person 4 consumer acceptance; no teammate message has been sent.

## B11: late-data repair and vintages



- [x] Define and version bounded daily feature/baseline/persistence/threshold dependencies; document downstream exposure and intraday replay requirements.

- [x] Publish two immutable private reference vintages and preserve all original bytes.

- [x] Verify 9,600-cell full/targeted parity, 52 later changed thresholds, unaffected dates and separate consumer readback; publish the diff manifest.

- [x] Prepare the downstream exposure/episode and serving-pointer request with exact partitions/manifests.
- [ ] Obtain Person 3/4 recomputation and consumer acceptance; no teammate message was sent.



## Shared acceptance and handoff



- [ ] Co-review methodology, leakage, prior-only histories, null cases, and boundaries with Person 3.

- [ ] Join recovery/publication checks with Persons 1 and 4 once downstream inputs exist.

- [ ] Supply exact fixture values and pre-sigmoid drivers for benchmark parity.

- [x] Record commands, versions, inputs, results, manifests, coverage, and remaining blockers in ticket evidence and the [current review readiness report](PUSH_READINESS.md).

- [ ] Review the final diff with the user before commit/push/PR.



Short real releases establish parser/integration behavior. They do not supply the long warm-up needed for calibrated historical alerts. Keep insufficient-history outputs explicit and request a bounded historical scope with the team.


B02 implementation and local pilot evidence: [B02_AS_OF.md](B02_AS_OF.md), [B02_ACCEPTANCE.json](B02_ACCEPTANCE.json). Methodology remains draft; the B02 pilot is not a Spark/Silver publication.

B03 code and local edge-case/pilot verification: [B03_GEOGRAPHY.md](B03_GEOGRAPHY.md), [B03_ACCEPTANCE.json](B03_ACCEPTANCE.json). H3 IDs are strings; Person 3 resolution agreement and shared-site acceptance remain pending.

B04 local private Parquet release and consumer readback passed. See [B04_SILVER.md](B04_SILVER.md) and [B04_ACCEPTANCE.json](B04_ACCEPTANCE.json) for Dataproc/peer-account status; canonical publication remains gated.
