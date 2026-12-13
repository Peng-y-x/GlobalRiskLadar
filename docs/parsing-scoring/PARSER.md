# B01 typed parser: use and boundaries

The parser implements the B01 source-record stage from the supplied parsing/data-quality/scoring handbook. It does not implement B02 deduplication/joins, B03 country conversion/H3, B04 immutable Silver publication, B05 GKG article-region semantics, or risk calculations. Methodology and consumer schemas remain proposed until reviewed.

## What it does

- Uses ordered 61 / 16 / 27 field layouts verified against [pinned official codebooks](SOURCE_LAYOUTS.md).
- Removes one record terminator only, preserves raw bytes/hash through provenance, and keeps original source strings, including trailing blanks.
- Parses scalar types, timestamps, source IDs, and the seven-component GKG tone vector. Preserves complex GKG source columns for later B05 interpretation.
- Rejects invalid required fields, UTF-8, and record widths into quarantine. Keeps optional-field failures as null with reasons. Counts accepted and rejected input records before any deduplication.
- Keeps event IDs and CAMEO codes as strings; validates finite numbers, bounds, and integer overflow.
- Checks supplied file/record identities and payload hashes. Trustworthy source-context errors stop the run instead of inventing valid quarantine keys.
- Distinguishes original-archive parsing from a Bronze Delta export. The smoke report never claims immutable Silver publication or formal score validation.

## Local commands (PowerShell)

The parser and its tests use the Python standard library and support Python 3.11+. They require no new package installation. The upstream offline Parquet profile in `role_a/` remains a separate Python 3.11/NumPy/PyArrow environment.

```powershell
Set-Location 'C:\Users\HP\Downloads\GlobalRiskLadar-Person2'
python -m unittest discover -s tests -v

python scripts/parse_gdelt.py --manifest Role_A_Project_Files/lastupdate.txt --source-fixtures Role_A_Project_Files/B-fixtures --input-release-id fixture-five-lines-v1 --release-id fixture-parser-smoke-v1 --run-id b01-fixture --output artifacts/b01-fixture
```

Expected sample input/accepted counts are 5 per feed, with zero rejected rows. Fixture mode is enforced for source snippets. Output directories must be new: change the output path for a repeat run; existing results are never overwritten.

To parse the full verified original archives already downloaded during this chat:

```powershell
python scripts/parse_gdelt.py --manifest Role_A_Project_Files/lastupdate.txt --archive-dir 'C:\Users\HP\Documents\Playground\gdelt-input-samples\full-release' --input-release-id gdelt-original-20261128230000 --release-id b01-original-parser-smoke-v1 --run-id b01-original --output artifacts/b01-original
```

This particular input directory is laptop-local and not part of the repository. On another machine supply your own readable verified archive directory. The runner verifies each archive's compressed byte count, manifest MD5, exact member name, bounded uncompressed size, and ZIP CRC while reading. It does not download files. Expected raw input counts are 236 Events / 906 Mentions / 424 GKG; parser results still need their own accepted/rejected accounting.

## Output artifacts

- `events.jsonl`, `mentions.jsonl`, `gkg_articles.jsonl`: accepted typed observations with source provenance and `source_values` for every ordered source field.
- `quarantine.jsonl`: one primary rejection per failed input record.
- `quality_report.json`: success marker for this parser run, counts by feed/file, raw bytes, ordered content digests, configuration hash, data mode, and overlapping field diagnostics.

`input_rows = accepted_rows + rejected_rows` is checked per feed. Optional missing/invalid fields are diagnostics on accepted records and are not added to rejected totals. A successful parser run may include rejected records; use `--fail-on-rejected` for exit code 2 in that case. Fatal source/config/integrity errors exit 1 and do not publish a successful report for that run. Exit 0 means the parser completed, not that later scientific acceptance is complete.

Per-file digests match the upstream convention: concatenate each 32-byte record ID with its 32-byte payload SHA-256 in source line order, then SHA-256 the concatenation. Global ordered ID/payload digests hash their respective concatenated 32-byte hashes in processing order. Hashes always describe original bytes including line endings. A Git checkout may translate sample line endings; fixture output hashes describe the actual checked-out bytes, while verified ZIP outputs describe original provider bytes.

## Reading a Bronze export

`parse_record(SourceRecord(...))` accepts original binary payloads directly, so a later Spark adapter can use it without rewriting source text. The local CLI also accepts a portable JSONL export containing the existing `grr.bronze.v1` fields and strict base64 `raw_b64` for the exact binary payload:

```bash
python3 scripts/parse_gdelt.py --bronze-jsonl /path/to/bronze-v0.jsonl --input-release-id gdelt-20261128T2300Z-v1 --delta-version 0 --release-id b01-bronze-smoke-v1 --run-id b01-bronze --output /path/to/new-output
```

The CLI does not itself read Delta or prove the export was taken at the declared version. Exporting and validating a frozen Bronze snapshot/readback is stage 4 integration work. The synthetic unit test covers the adapter shape and payload checks only. Do not substitute raw ZIP counts for an actual Bronze parser run.

## Contract updates made for B01

The typed draft schemas now include full `source_values`, source URL/checksum, explicit input format, and nullable `input_delta_version` for non-Delta inputs. Events have `geo_status=not_normalized` instead of implying completed B03. GKG `report_time` permits null for the documented DATE=0 sentinel. Country and H3 outputs remain unset; Mention joins are `not_evaluated`.

The configuration's field-mapping verification status was updated and its canonical digest regenerated; scoring defaults remain unchanged and unfrozen. The prior stage 2 configuration/digest is retained under `configs/model/history/`. Synthetic score examples reference the current proposed digest. These small draft amendments require consumer review before final versioning.
