# B01 Dataproc parser integration

Observed December 7, 2026, using account `hk4469_nyu_edu`.
Input: `gdelt-20261128T2300Z-v1`, Delta version **0**.
Spark application: `application_1788279331828_14645`; Python 3.11.14.

| Feed | Input | Accepted | Rejected |
|---|---:|---:|---:|
| Events | 236 | 236 | 0 |
| Mentions | 906 | 906 | 0 |
| GKG | 424 | 424 | 0 |
| Total | 1566 | 1566 | 0 |

The actual Delta rows matched the frozen release's file receipts, raw byte totals,
record identities, payload hashes, and ordered content digests. The parser emitted
`B01_INTEGRATION_OK`. A separate Python process emitted `READBACK_OK` after checking
output hashes, unique source keys, provenance and reconciliation. After download,
all 1,566 rows also passed the draft JSON schemas on the laptop. All 31 local tests
passed. The local parser source hashes match the source run on Dataproc.

## Evidence

- [Quality report](B01_DATAPROC_QUALITY_REPORT.json)
- [Laptop schema readback](B01_DATAPROC_SCHEMA_READBACK.json)
- Local outputs and logs: `artifacts/dataproc/grr-b01-integration.IpSu0f/` (Git ignored).
- HDFS outputs and log: `/user/hk4469_nyu_edu/global-risk-radar/parser-integration/grr-b01-integration.IpSu0f/`.
- Downloaded archive SHA-256: `9c8f1b263bda90f313ba59758c28366117fbaa58e7228d47d21b9bbe06ffe604`.
- Uploaded runtime ZIP SHA-256: `3d8df78202acbf2dbe49350eaf4f747ce84c5604e080d6bfc467aeeb73f97a80`.

The Spark launcher remained alive after the parser and readback success messages;
its driver was sent SIGTERM after evidence was archived. A clean launcher exit code
is therefore not claimed. The bounded parser and output checks completed before cleanup.

## Reproduce on Dataproc

Copy the project source, configuration and two integration scripts to a fresh private
directory on the cluster. Supply the handoff's Delta 3.3.3 Spark and storage JARs.
The input manifest URI is an HDFS path, not a Linux local path.

```bash
BASE=/tmp/grr-yp2933-hk4469-gPJry5
# From the transferred project root; set DELTA_JARS to the two handoff JAR paths.
spark-submit --master yarn --deploy-mode client \
  --num-executors 1 --executor-cores 1 --executor-memory 1g --driver-memory 1g \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.sql.shuffle.partitions=2 \
  --conf spark.databricks.delta.snapshotPartitions=2 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --jars "$DELTA_JARS" scripts/validate_bronze_snapshot.py \
  "$BASE/clean/release.json" --output "$RUN_DIR/output" --run-id "$RUN_ID"
python scripts/readback_parser_outputs.py "$RUN_DIR/output"
# On the laptop, with jsonschema installed:
python scripts/readback_parser_outputs.py PATH_TO_OUTPUT --schemas contracts/parsing-scoring
```

Use a new output directory; the reader refuses an existing directory. The default
10,000-row bound is intended only for this small integration release.

## Scope remaining

This completes the B01 shared-Delta parser integration. These typed JSONL artifacts
are not a published Silver release. Deduplication and as-of selection (B02), country
and H3 normalization (B03), immutable Silver publication (B04), GKG article-region
semantics (B05), and feature/scoring stages remain pending. Methodology remains draft.
The temporary shared input location was reconfirmed for this run; future runs need
the share retained or a durable replacement. No commit, push or PR was performed.
