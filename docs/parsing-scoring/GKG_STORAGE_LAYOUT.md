# Historical GKG storage and reader

The private historical run and fresh full consumer are complete. All 39,921,994 GKG rows passed logical regeneration/hash verification. Git publishing remains on hold. See [the completed handoff](HISTORICAL_COMPLETION.md).

Core monthly Silver keeps its original 26 physical columns in Zstd Parquet. An old core directory may be retired only after its compressed replacement passes independent verification and its new catalog reference is committed. The approved scope is the exact 31 directories in `reviewed-retirement-manifest.json`.

GKG retains all 26 logical Silver fields. To fit the account's storage allocation, the proposed physical encoding `grr.gkg.derived_json.v1` stores the 25 other fields and a binary SHA-256 of `gkg_parsed_json`. The large JSON is a deterministic parser result from the retained `typed_json` and observation identity. The logical reader regenerates it with the frozen parser, configuration and H3 dependency. It checks the decoder resource fingerprint; an independent consumer additionally checks every regenerated JSON against its saved hash.

Each GKG receipt explicitly records `storage_encoding`, `encoding_resource_fingerprint`, the logical `schema`, the `physical_schema` and exact Parquet inventory. A direct `spark.read.parquet` reads the physical layout. Use the logical reader for the full Silver interface:

```python
from grr.transform.derived_gkg_json import read_record

# record: one GKG entry from the final, verified release manifest
# project: extracted pinned release source on the driver
# grrproject: the matching src/configs archive distributed to executors
silver = read_record(spark, record, project, "grrproject", verify_hashes=True)
```

The matching release code ZIP and dependency archive must be provided to Spark. The final handoff must identify their hashes and the final `_VERIFIED` root. An encoded table without these resources is not the complete logical interface.

Before enabling full GKG processing, two separate Spark applications must pass a real 151,247-row pilot. Checks include all 26 logical columns, complete row-hash multisets with multiplicity, schema, row count and every derived JSON hash. The original pilot remains intact. This pilot is a storage check, not proof of the full historical run.

The final full consumer must check all 452,939,604 inputs across 1,189 releases, including regeneration/hash checks for all 39,921,994 GKG rows, persisted features, GKG association/coverage outputs and core score constraints. Only then may the candidate be described as complete.

This changes storage materialization only. It does not approve the GKG theme dictionary, enable GKG scores or enable formal alerts. Source gaps remain missing and methodology remains draft.
