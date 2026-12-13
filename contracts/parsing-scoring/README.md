# Proposed parsing and scoring contracts

Status: **draft, not frozen or team-approved**. These schemas are design artifacts for review. The schemas describe contracts; B01 parsing and B02 reference selection are implemented separately. Scoring, final Silver storage, and publication remain pending. P04 acceptance and cross-team consumer checks remain pending.

## Upstream compatibility

Consume the existing `grr.bronze.v1` contract from [the upstream handoff](../../role_a/HANDOFF.md). Keep its `record_id`, `file_id`, `archive_member`, one-based `line_no`, exact binary `raw_payload`, and `payload_sha256` intact. Bronze timestamps are strings today; preserve their source value while producing explicit UTC typed Silver timestamps.

`input_release_id` refers to the frozen Bronze manifest, while `release_id` identifies the new output release. Do not rename a copied input release as a new Silver release. Read the committed Delta version from the input manifest and pin it.

The source field arrays in the typed schemas preserve ordered raw strings and trailing blanks. Their widths are confirmed for the sampled layout. Top-level codebook mappings, field-specific required/optional policies, and timestamp parsing are implemented and documented in [B01 source layouts](../../docs/parsing-scoring/SOURCE_LAYOUTS.md). Nested GKG interpretation remains B05 work.

## Schema inventory

The original nine `*.schema.json` files use JSON Schema Draft 2020-12, require named fields, and reject unknown properties. JSON documents use UTC RFC 3339 timestamps ending in `Z` or `+00:00`, date strings, finite JSON numbers, explicit nulls, and string identifiers. Delta/Parquet adapters will use typed UTC timestamps and date columns; bytes stay binary upstream rather than being decoded and rewritten. Non-finite numbers must be rejected before JSON serialization or storage.

| Schema | Grain / purpose |
| --- | --- |
| `events` | One accepted source event observation, preserving 61 ordered source strings and source provenance |
| `mentions` | One accepted Mention observation, preserving 16 ordered source strings and document/join identity |
| `gkg_articles` | One accepted GKG observation, preserving 27 ordered source strings and parsed article tokens |
| `gkg_article_regions` | One distinct selected article-region association at a cutoff |
| `quarantine` | One primary rejected-record row; extra field diagnostics can be stored in the quality report |
| `region_features` | Sufficient statistics and raw features per region/window/variant/vintage/release |
| `baselines` | One component's prior-only history statistics and standardized value |
| `risk_scores` | Region score, component values, eligibility, and a separately eligible threshold |
| `release_manifest` | Versioned inputs, output locations, counts, completeness, and consumer-check state |

`x-primary-key` is design metadata, not an automatic uniqueness check. Dataset validation must enforce it. Source observation keys retain parser/input versions; analytical event/document deduplication is separate. Each output release must have one consistent method/configuration and geography contract per declared table/variant; record a new release when these change. `variant` must resolve to an explicit component recipe, not just a display label.

## Invariants for implementation and review

JSON Schema checks row shape and some status/null relationships. The following relational and arithmetic checks require later implementation; they are not satisfied merely by validating these files:

- Source identity and payload hash match the frozen Bronze records. `raw_pointer` identifies the exact source record through the manifest plus record ID, not an unverified mutable filename.
- Input rows equal accepted rows plus rejected rows before deduplication or article expansion. Accepted rows with optional-field problems remain accepted and carry `field_reasons`. Quarantine has one deterministic primary failure per rejected input. Overlapping diagnostics are not added to rejected totals.
- All timestamps are UTC. Windows have start < end; source inclusion respects the frozen availability/cutoff rule. A latest contributing input cannot be after the cutoff. Publication is no earlier than its contributing data.
- Country/H3 keys use distinct `region_kind` namespaces. B01 event rows explicitly use `geo_status=not_normalized`; real country/H3 normalization remains B03. H3 cell IDs are strings. The crosswalk and geographic version must be pinned before a real Silver release. Cell eligibility requires the approved source precision and valid coordinates.
- Document identity is source-collection-qualified. Deduplicate per event/window for severity and per region/window for tone. Same-document tone selection and observation tie-breaks remain explicit proposed choices.
- A GKG article contributes at most one denominator row per eligible region/window. Conflict count <= event count and matched-theme article count <= GKG article count. A zero denominator yields null plus a reason.
- Baseline history excludes the current day/window and follows calendar boundaries, not merely the previous N rows. Missing days stay missing. `utc_slot` is null for daily baselines and present for rolling snapshots.
- The core variant requires V/S/T/P; the GKG variant also requires G. For required components, all standardized values must be present before averaging. Each pre-sigmoid driver contribution is z / number_of_required_components; their sum is u.
- Score = 100 * stable_sigmoid(u). The score is a relative anomaly index, not a disruption probability. A null score requires quality reasons. A present score may legitimately have no threshold.
- Thresholds use prior eligible scores from the same region/variant/grain. Crossing is strictly score > threshold. Intraday provisional scores cannot inherit daily thresholds. `publication_status=publishable` requires approved methodology and eligible component/baseline versions, regardless of what a single row schema allows.
- Restatements never erase as-published releases. A release's data mode must agree with its records; synthetic history must remain labelled fixture even if its shapes match real data.
- Release output manifests require immutable/versioned locations and readback checks. Delta outputs require `delta_version`; non-Delta outputs require content digests or a defined immutable inventory. Check these requirements before publication.

## Synthetic review examples

- [Score 50 with no eligible threshold](examples/score_present_threshold_absent.json): four standardized zeros, eligible fixture score, insufficient threshold history.
- [Score unavailable](examples/score_insufficient_history.json): null components and score, explicit baseline history reason, no manufactured zero.

Both examples are **synthetic**, have `data_mode=fixture`, and are not results computed from the November Bronze release. Example hashes identify the proposed configuration, not approval of it.

## P04 boundaries

Persons 1, 3, and 4 still need to review and directly read their relevant examples. Exposure, assets, traffic, labels, alert episodes, serving publication, and benchmark contracts belong to their respective producers. This draft records dependencies rather than silently defining those producers' final schemas. Remaining edge-case fixtures and sample reading tests are planned implementation work.

## Versioning

Names ending `.proposed` are explicitly draft contracts. Do not claim final `v1` compatibility until owners agree on the field mapping, keys, types, and semantic invariants. Retain old draft/release evidence when revising. Breaking keys/types or method changes require a new version, new configuration hash, and consumer review. B01 has amended the typed drafts with full `source_values`, source checksums/URL, explicit input format, nullable Delta version for non-Delta input, and nullable GKG report time for the documented DATE=0 sentinel. These drafts are not yet frozen.

## B02 reference snapshot addition

`b02_snapshot.schema.json` adds the bounded reference wrapper, observation versions, joins, distinct documents, and reconciliation counts. Read [B02 semantics and commands](../../docs/parsing-scoring/B02_AS_OF.md). The wrapper retains operational replay references separately; reconstruct the B01 row by merging a reference into its typed record. This addition remains draft and does not change the upstream or B01 keys.

## B03 geography additions

`event_geography.schema.json` records selected source observation/version, original and mapped country, precision, original/normalized coordinates, H3, quality status and geography versions. `event_regions.schema.json` defines distinct, namespaced selected event-region assignments. See [B03](../../docs/parsing-scoring/B03_GEOGRAPHY.md); these remain draft and do not alter the upstream or B01 schema keys.

## B04 private Silver contract

`private_silver_manifest.schema.json` describes an immutable private Parquet release with separate base-commit/worktree provenance, source/config/schema/data hashes, typed table schemas, coverage limits, and an independent-read gate. It is an additive draft contract. See [B04](../../docs/parsing-scoring/B04_SILVER.md).

## B05 GKG association snapshot addition

`gkg_association_snapshot.schema.json` introduces a draft, versioned article-observation/reference wrapper and `grr.gkg_article_region.v2.proposed` associations. `region_kind` is `country` or `cell`, matching B03. `approved_theme_match` is nullable with an explicit evaluation status while theme approval is pending. The earlier `gkg_article_regions.schema.json` is an unused legacy proposal; its Boolean-only match and `h3` namespace cannot represent this state. It is retained for review, not silently reinterpreted. This is an additive private reference packet, not a new B04 Silver table or an accepted downstream contract. See [B05](../../docs/parsing-scoring/B05_GKG.md).

## B06 daily reference snapshot addition

`b06_daily_snapshot.schema.json` defines `grr.daily_features.v1.b06.proposed` rows with country/cell region keys, raw core features, sufficient statistics, component support, draft/coverage status and event/document provenance. `region_features.schema.json` remains an unused earlier publication proposal: its `h3` namespace, mandatory GKG counts and publication/model fields are incompatible with this private core reference. It has not been silently amended or treated as accepted. The new reference wrapper records source lineage in its packet manifest, without inventing a publication time or formal scoring release. See [B06](../../docs/parsing-scoring/B06_DAILY_FEATURES.md). Owner/consumer review is pending.

## B07 baseline reference addition

`b07_baseline_snapshot.schema.json` defines draft B07 observation envelopes and baseline/warm-up rows. It uses country/cell, explicit knowledge cutoffs, prior calendar dates and source observation IDs; publication/alert fields are not invented. `baselines.schema.json` remains the earlier unused publication proposal with an incompatible `h3` namespace and required publication/model metadata. The additive reference needs owner/consumer acceptance before a production contract is frozen. See [B07](../../docs/parsing-scoring/B07_BASELINES.md).

## B08 risk/threshold reference addition

`b08_risk_snapshot.schema.json` defines draft source envelopes and reference score rows with fixed required-component drivers, support, masks, policy/model/source IDs, separate score/threshold status, prior threshold dates/IDs and strict `reference_crossing`. `alerts_enabled` is always false. The older `risk_scores.schema.json` production proposal remains unchanged: its `h3` region namespace and required release/publication/vintage fields do not describe this bounded private reference. Owner/consumer acceptance is pending. See [B08](../../docs/parsing-scoring/B08_RISK.md).

## B09 private Spark release

`b09_spark_release.schema.json` records the private candidate/ready protocol, exact physical Spark schemas for each case/table, Parquet file inventories, checks, versions and code/input archive hashes. Native rows use `b09_schema_version`, country/cell keys, `known` reference knowledge time, run/release IDs and disabled alerts. Their native feature IDs intentionally differ from Python reference content IDs; parity uses explicit logical keys/statistics/reasons and the declared float tolerance. C05/D05 samples retain their native schema and are not silently cast into the older production proposals. See [B09](../../docs/parsing-scoring/B09_SPARK.md).


## B10 distributed bridge and B11 reference vintages

The additive B10 native Delta contract is documented in [B10_STREAMING.md](../../docs/parsing-scoring/B10_STREAMING.md); its executed physical schemas and committed versions are retained in the private streaming evidence. It uses flat raw/support/driver fields and a query contract, rather than silently casting into the bounded JSON reference schema. Read only committed epoch receipts. The B11 private reference contract is documented in [B11_REPAIR.md](../../docs/parsing-scoring/B11_REPAIR.md): create-only manifest/marker, hashed selected input versions, keyed stage cells, explicit old/new source identities, bounded plan, diff, vintage and parent manifest. Neither contract implies consumer acceptance or a scientific freeze.
