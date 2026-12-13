# B04: private typed Silver persistence and quality

This implementation writes a new immutable **private draft** release. It does not
declare P02/P04 frozen, Person 3 geography approved, B05 complete, or historical
coverage sufficient for calibrated scoring. No commit, push, PR or team message
is performed by this stage.

## Physical tables and keys

Tables use typed Parquet, partitioned by UTC `available_day`, with explicit Arrow
and Spark schemas. IDs and H3 cells remain strings; UTC times use microsecond
timestamps, dates use date32, integers use int64, and source fields are typed nested
structs/arrays/maps. Original source strings, empty/trailing fields, payload hashes
and immutable raw pointers remain accessible in `source_record` and provenance.

`events`, `mentions`, `gkg_articles` and `quarantine` preserve the source version key
`(record_id,input_release_id,parser_version)`. Exact replays collapse only at that
source key and retain multiplicity and every distinct operational reference.
`events` includes all accepted observation versions plus `selected_as_of`; a separate
`selected_events` table contains the chosen analytical event version. Mentions carry
cutoff-specific joins; `orphan_mentions` retains unmatched rows without discarding
their original times. Source occurrences and provider availability remain distinct.

Additional typed tables are `geography`, `event_regions`, `event_documents`,
`documents`, and `region_documents`. GKG retains its B01 parsed source structure;
`nested_semantics_status=B05_article_region_semantics_pending` prevents implying
that article-region semantics are already implemented.

`silver_release_id`, `silver_run_id` and `silver_schema_version` describe this new
layer. Embedded B01 `source_record` metadata remains unchanged. The original B01
JSON contracts are not silently replaced. Physical schemas are saved inside each
release and the new `private_silver_manifest.schema.json` describes its manifest.

## Immutability and independent read gate

The builder verifies frozen B01 file/manifest hashes, schema/context/counts and per-file
record-ID/payload digests, then checks B02/B03 source relationships. It refuses an
existing output directory. Files are written only into a new run-specific namespace.

Before readiness, a fresh interpreter uses the release's checksum-verified archived
code to reopen persisted Parquet. It verifies physical types, keys, partitions,
observed availability bounds, logical row hashes, joins and reconciliation. A failure
leaves a diagnostic candidate without `release.json` or `_SUCCESS`. After success,
the builder writes a final immutable manifest and its `_SUCCESS` digest marker.
The standalone reader refuses incomplete or changed releases.

Parquet outputs have `delta_version=null`: table identity is the immutable release
directory plus schema/content/file hashes. Input Bronze is still explicitly pinned
to Delta version 0. No Delta transaction log or Delta compaction is claimed for Silver.
The separate Spark handoff can read Parquet using the cluster's existing Spark,
without Arrow, H3, a producer checkout or Delta JARs.

The tracked Git parent is labelled `base_commit`, with
`code_state=uncommitted_worktree`. The exact code/config/schema/test snapshot is
archived and content-hashed; the parent commit is not represented as containing the
new implementation. Dependencies are pinned in `requirements-silver.txt` and
`requirements-geo.txt`. They are installed only into this project's `.venv`.

## Quality and coverage

Raw parse counts reconcile input = accepted + rejected by feed. Unique source
versions plus replay rows reconcile to their pre-deduplication counts. Derived views
overlap and must not be summed as additional source records. The quality report
records duplicates/versions/conflicts, orphan joins, geography, optional-field
diagnostics, nominal source intervals, as-of window/cutoff, table rows/bytes/files,
changed keys, source/config/code hashes and known gaps.

This first snapshot compares changed keys against an empty baseline; it does not
assert that historical revisions never occurred. Actual ingestion lateness is
`not_measurable_from_provider_slot_proxy`, with `late_rows=null`. Occurrence age is
not labelled lateness. The one provider slot does not establish complete daily or
historical coverage; `data_complete=false` remains explicit.

The small pilot is written with one coalesced file per table/date where possible.
No existing release is rewritten. A synthetic test writes fragmented and coalesced
copies into separate directories and proves identical logical keys and hashes.

## Reproduce and consume

```powershell
$py='.venv/Scripts/python.exe'
& $py -m unittest discover -s tests -v
& $py scripts/build_private_silver.py --b01 artifacts/dataproc/grr-b01-integration.IpSu0f/output --b02 artifacts/b02/pilot-20261207 --b03 artifacts/b03/pilot-20261207 --output artifacts/silver/grr-silver-20261128T2300Z-private-v1 --release-id grr-silver-20261128T2300Z-private-v1 --run-id b04-20261207 --base-commit c43109838e32aaa2aea97c186d4da8f490dcefa2
& $py artifacts/silver/grr-silver-20261128T2300Z-private-v1/handoff/read_silver_release.py artifacts/silver/grr-silver-20261128T2300Z-private-v1
```

Use a new output/release ID for another run. The standalone Arrow reader needs the
pinned Silver dependencies but no producer checkout. A copied release remains
readable because its manifests use relative data/schema/provenance paths.

On Dataproc, use the bundled `handoff/read_silver_spark.py` with the private HDFS
release URI and a new local `--report` file. It verifies every archived file SHA-256,
the manifest marker, Spark physical types, counts, exact primary keys, dates, and
logical content hashes. HDFS storage and independent Spark results will be recorded
in B04_ACCEPTANCE.json after observation. Any failed access is recorded verbatim.

Files under the owner's private HDFS directory are not automatically readable by
teammates. The reader, schema, fixture and release evidence form a reviewable handoff;
Person 3/4 account consumption remains pending until approved access is arranged.

## Observed local result

All **86 tests passed**, including 14 B04 checks. Both the actual pilot and the
synthetic packet passed separate-process persisted readback and the final manifest
passed its JSON schema. The synthetic quarantine row and empty real quarantine
both retain explicit physical schemas. Fragmented/coalesced fixture output hashes
match exactly. Source input = 1,566 accepted + 0 rejected.

| Private table | Rows |
|---|---:|
| events | 236 |
| mentions | 906 |
| gkg_articles | 424 |
| quarantine | 0 |
| selected_events | 236 |
| orphan_mentions | 649 |
| geography | 236 |
| event_regions | 378 |
| event_documents | 257 |
| documents | 61 |
| region_documents | 120 |

Real directory: `artifacts/silver/grr-silver-20261128T2300Z-private-v1/`.
Synthetic directory: `artifacts/silver/grr-silver-b04-fixture-v1/`.
The real provider interval is November 28, 2026, 23:00 to 23:15 UTC, end exclusive;
it is not a complete feature day. All 11 pilot tables fit in one file each, so no
rewrite/compaction of the immutable pilot was needed.

[Acceptance evidence](B04_ACCEPTANCE.json) records commands, hashes, coverage,
versions, counts, bytes and remaining integration status.

## Observed Dataproc readback

The frozen bundle was SHA-256 verified after upload, stored under an owner-only HDFS parent (mode 700), and independently reopened with the bundled Spark reader. Every release-file digest, physical table type, row/key count, date partition and logical content hash matched.

Private owner URI: `/user/hk4469_nyu_edu/global-risk-radar/silver/grr-silver-20261128T2300Z-private-v1/release`

Spark application: `application_1788279331828_14650`. Driver completion: `SIGTERM_after_success_exit_143`.

[Spark receipt](B04_DATAPROC_READBACK.json) and [acceptance record](B04_ACCEPTANCE.json) retain the observed result. Person 3/4 account consumption still requires approved access; this check used the release owner account. No canonical publication or Git publication was performed.
