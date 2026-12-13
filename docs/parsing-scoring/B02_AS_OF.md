# B02: deduplication and time-aware records

Status: implemented and locally verified on the actual B01 Dataproc outputs plus
synthetic edge cases. Methodology and contracts remain **draft**, pending team review.
No additional Spark job or Silver publication is claimed for B02.

## Identity and selection

`src/grr/transform/as_of.py` is a pure, bounded reference transform. Its source inputs
are accepted B01 Event and Mention records. It preserves source-record identity and
the source version key `(record_id,input_release_id,parser_version)`. Each source
version has a stable observation ID. Exact replays of that key collapse to one
observation while retaining replay counts and sorted input run/release/raw-pointer
references. Conflicting payloads or values for an immutable source version fail the
run. Republishing the same source in another input release retains another source
version, not another analytical event or document.

Events use `gdelt:event:<event_id>` analytical keys. At a cutoff, select the greatest
`(available_at,record_id,observation_id)` among eligible observations. All eligible
observation versions remain readable. `first_available_at` means the earliest among
the supplied eligible observations; it is not proof of historical first publication.

Document identity is `(source_collection,exact_source_document_id)`, using the B01
document hash. URLs are not normalized and hostnames do not replace collection IDs.
Retain repeated Mention observations as provenance; use one event/document pair per
window for severity support. Resolve tone from the latest eligible matched Mention,
with the same tie-break. A latest null tone stays null; no older-value fallback.

`resolve_region_documents` takes explicit B03 event-region assignments, deduplicates
assignments, and resolves one document per region/window. It restricts to each
region's events before tone selection. Country and cell namespaces remain distinct.
B02 does not invent normalized countries or cells.

## Draft time policy and orphan handling

Policy: `configs/model/deduplication.v1.proposed.json` plus its canonical SHA-256.
The existing methodology configuration and B01 provenance remain unchanged.

- Cutoff is inclusive: `available_at <= cutoff`; windows are UTC `[start,end)`.
- Select an event as of the cutoff **before** filtering the selected version into
  the window. This follows the draft latest-observation/window policy, not an
  independently frozen historical cohort rule. Revisions at a later cutoff may move
  a selected event into another window in a newly computed vintage.
- Join by event ID, selected event in the window, and same UTC availability day.
- Preserve original Mention time separately. An orphan records
  `no_eligible_event_at_cutoff`, `selected_event_outside_window`, or
  `different_UTC_availability_day`. Never inspect future events to label an earlier
  orphan as a future match: that would leak future knowledge into diagnostics.
- To reconcile an orphan, union retained source observations with newly eligible
  inputs and build a **new** cutoff snapshot. Old outputs remain unchanged. The CLI
  refuses existing output directories. An incremental persistent state store is
  outside this bounded reference stage.

Source availability remains the B01 maximum of source timestamp and Bronze slot,
which is a provider proxy rather than verified historical first-seen time.

## Outputs

The runner writes `event_observations`, `mention_observations`, selected `events`,
window `mentions`, `orphans`, `event_documents`, and distinct matched `documents` as
JSONL, plus `snapshot.json`, `policy.json`, and a hashed `run_manifest.json`.
The draft `b02_snapshot.schema.json` defines the wrapper contract. Observation
`typed_record` plus each `source_references` entry reconstructs the complete B01
typed row, which the readback validator checks against its original schema.

The snapshot ID hashes the policy/context and analytical rows, independent of run
time, arrival order, exact replay multiplicity, and excluded future input. Full-input
counts and input-file hashes are separate diagnostics and can change when a future
file or replay is added. Version/conflict diagnostics overlap and must not be added
to mutually exclusive reconciliation totals.

## Verification and reproducible commands

All **52 tests** passed: 31 existing checks plus 21 B02 tests, including source-order
reversal, exact replay provenance, legitimate event/document multiplicity, collection
identity, time boundaries, stable ties, future-data injection, orphan reconciliation,
null/conflicting tone, region restrictions, corrupted-output readback, and reader bounds.

```powershell
python -m unittest discover -s tests -v
$inputDir='artifacts/dataproc/grr-b01-integration.IpSu0f/output'
python scripts/select_as_of.py --events "$inputDir/events.jsonl" --mentions "$inputDir/mentions.jsonl" --start 2026-11-28T00:00:00Z --end 2026-11-29T00:00:00Z --cutoff 2026-11-29T00:00:00Z --output artifacts/b02/pilot-20261207
python scripts/select_as_of.py --verify artifacts/b02/pilot-20261207 --schemas contracts/parsing-scoring
```

The output directory must be new. Use a different run directory to repeat this
example after the delivered pilot. The reader caps combined Events/Mentions at
10,000 rows and each input file at 256 MiB; distributed scaling belongs to later work.
JSON Schema readback uses the already installed `jsonschema` package.

Real input is the verified B01 output from Bronze release
`gdelt-20261128T2300Z-v1`, Delta 0, Spark application
`application_1788279331828_14645`. B02 itself runs locally on these downloaded outputs.

Synthetic inputs live in `tests/fixtures/b02/`, visibly marked `data_mode=fixture`,
with independent expected counts and illustrative sufficient statistics. Run the
same CLI with those two files and cutoff `2026-11-28T23:10:00Z` into another directory.
Expected: 2 selected events, 4 matched Mentions, 1 orphan, 3 event/document pairs,
2 distinct matched documents, illustrative severity 6 and negative document tone 7.
These examples do not claim completed B06 feature/scoring implementation.

## Remaining scope

Review/freeze P02/P04 with the method owners. B03 normalizes geography; B04 publishes
immutable Silver datasets; B05 defines GKG article-region semantics; B06 onward
computes features and scores. This B02 stage has not committed, pushed, or opened a PR.

## Observed real pilot result

| Measure | Count |
|---|---:|
| Selected events | 236 |
| Window Mentions | 906 |
| Matched Mentions | 257 |
| Orphan Mentions | 649 |
| Distinct event/document pairs | 257 |
| Distinct matched documents | 61 |

All 649 orphans have event IDs absent from the supplied Events slice; the bounded
single-release history cannot establish that these are malformed records. They are
retained, with original time and source identity, for reconciliation with eligible
historical or later inputs. GKG inputs are unchanged and outside B02 selection.

The complete real input produced identical output under reversed source arrival.
Duplicating every real source row left the analytical snapshot and denominators
unchanged. An independent event-ID/document set calculation confirmed the pilot
join and distinct counts. A separate process reopened both pilot and fixture outputs
and validated hashes, inventories, joins, counts, B02 schema, and reconstructed B01
schemas. [Machine-readable acceptance](B02_ACCEPTANCE.json) records exact commands,
input/code hashes, policy, counts and snapshot IDs. Full output is under
`artifacts/b02/pilot-20261207/` and `artifacts/b02/fixture-20261207/` (Git ignored).
