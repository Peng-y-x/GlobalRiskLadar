# Global Risk Radar

Start with the [NYU Dataproc handoff](role_a/HANDOFF.md) for the 2024 historical data and the recorded Kafka recovery test. The approved course account is required for HDFS. Code, commands and compact evidence are in Git. Bulk data, JARs and the full daily index stay on Dataproc.

| Task | Start here |
|---|---|
| Check counts and gaps without cluster access | [Coverage](role_a/COVERAGE.md) · [Verified summary](role_a/formal/closeout/summary.json) |
| Parse Bronze into Silver | [Daily manifests and reader checks](role_a/HANDOFF.md) |
| Align PortWatch dates and case studies | [Coverage limits](role_a/formal/closeout/README.md) |
| Reproduce the ingestion pipeline | [Formal run code and prerequisites](role_a/formal/README.md) |
| Inspect streaming recovery or plan a joint test | [Recovery runbook](role_a/RECOVERY.md) · [Access status](role_a/access-matrix.csv) |
| Review earlier pilots | [Original Dataproc pilot](Role_A_Project_Files/README_en.md) · [Role A setup](role_a/README.md) |

From a Python 3.11 checkout, the first command checks the archived summary and its hashes. The second runs a small synthetic producer test. Neither requires a broker.

```bash
python3 role_a/verify_handoff.py
python3 role_a/producer_checks.py
```

The formal run covers the 2024 evaluation year, earlier warm-up data and the Baltimore GKG window. The original multi-year proposal is broader. Cross-account Spark reads, shared service tests, downstream scores and full backup restoration require their own evidence.
