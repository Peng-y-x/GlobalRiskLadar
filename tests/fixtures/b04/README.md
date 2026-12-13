# B04 synthetic reference packet

`tests/silver_fixture.py::make_fixture` deterministically constructs six original-byte
fixture records, their frozen per-file ID/payload receipts, and B01/B02/B03 outputs.
It uses the untouched raw samples as templates, marks every record `data_mode=fixture`,
and never represents the synthetic source as a real Delta table. `expected.json`
records the independently specified counts. The all-zero base commit used in unit
test releases is a fixture placeholder; real builds record the actual tracked parent
plus the exact archived worktree hash.

Cases include two legitimate versions of a maximum-int64 string event ID, leading-zero
CAMEO codes, Unicode, a matched Mention, an orphan, trailing empty fields, GKG's
documented DATE=0 null, and a quarantined malformed record. Tests also fragment and
coalesce Parquet into separate directories and compare exact logical keys/hashes.
