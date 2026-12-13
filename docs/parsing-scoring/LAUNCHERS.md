# Cluster launcher prerequisites

Local unit tests require no NYU services. Actual cluster jobs require Linux Python 3.11, the documented Spark 3.5.3/Delta 3.3.3 runtime, read access to input manifests and a prepared private runtime. Local source changes do not modify the frozen project already running on Dataproc.

## Historical handoff dependency

The historical launchers now require `--handoff-project`: a **separate** checkout of Person 1's upstream handoff at commit `6ff29c8862ad36026ec97119ec4990ba23fc002d`. This keeps the existing `role_a/` files in this branch intact. The prerequisite checker validates the verifier's SHA-256 and required adjacent metadata before starting a job.

On Dataproc, prepare a new path of your choosing:

```bash
git clone https://github.com/Peng-y-x/GlobalRiskLadar.git "$HOME/grr-upstream-handoff"
git -C "$HOME/grr-upstream-handoff" checkout --detach 6ff29c8862ad36026ec97119ec4990ba23fc002d
```

Required verifier hash: `7b001c931426b17f2702e844344931d8d84654ff88e807fb7dc8c760ed85b840`. The upstream verifier checks its full metadata and team-bundle checksums when invoked. An absent or changed verifier is an error; it is never silently skipped.

Pass `--handoff-project "$HOME/grr-upstream-handoff"` alongside the launcher's other required arguments. Use `python3 scripts/launch_historical.py --help` or `python3 scripts/launch_historical_recovery.py --help` to inspect them without starting Spark. The original historical run/recovery scripts intentionally pin the original account, releases and recovery state; do not use them as generic teammate ingestion tools or rerun completed backfills merely to test access. Use the independent readers against the final verified manifest instead.

## Current shared-v2 runtime

Use `scripts/launch_shared_v2_stream.py` with a new prepared `grr-shared-kafka.v2_*` namespace, explicit `--deps` and `--delta-dir`, and the current account's private `~/.grr-team-v2/` identity. The workspace must contain the matching frozen `project/`, code ZIP/manifest and successful independent reader proof. Follow [the verified v2 deployment](SHARED_KAFKA_V2.md) for the active namespace, certificate expiry and exact code hash. The independent upstream reader is pinned to commit `9b504c2b1e2b69b0cb1bbf8fd208ff4e409f85fe` in a separate checkout.

```bash
python3 scripts/launch_shared_v2_stream.py --work "$HOME/grr-shared-kafka.v2_NEW_RUN_ID" \
  --deps /path/to/prepared/linux-python-dependencies \
  --delta-dir /path/to/verified/delta-jars --max-cycles 1
```

The live adapter accepts only the reviewed three-broker profile, exact v2 Events/Mentions topics and Person 2 role. The v1 endpoint is retired; never point the v2 source at a v1 checkpoint. The running frozen deployment remains separate from this local checkout. For an intentional stop, create `STOP` in its private work directory and let the supervisor finish its active batch.

## Legacy v1 shared-stream runtime (archived)

The shared launcher accepts the prepared dependency and JAR directories explicitly:

```bash
python3 scripts/launch_shared_stream.py --work "$HOME/grr-shared-kafka.NEW_RUN_ID" \
  --deps /path/to/prepared/linux-python-dependencies \
  --delta-dir /path/to/verified/delta-jars --max-cycles 1
```

This is an invocation example, not a complete bootstrap. Before running it, prepare the work directory's `project/`, `shared-code.zip`, SHA-256 and file manifest, plus the successful independent `team-reader.log`/`team-reader-exit.txt`. The source archive must contain the helper modules alongside the scripts. Run the launcher from the checkout's `scripts/` path; copying only the launcher file elsewhere omits its imports.

The work directory must be directly under the current account's home and named `grr-shared-kafka.*`. Output and quota paths are derived from the current Unix login. Person 2's existing private `~/.grr-team-v1/` identity, role prefix, exact topics, TLS verification and connector/Delta hashes remain mandatory. This does not grant another account Person 2 access or renew a certificate. The dependencies must provide the existing Linux Arrow/H3 runtime, kafka-python and cryptography.

Prepare a **new namespace and code archive** for this revised launcher. Preserve existing deployed code, query contracts, checkpoints and transaction identities. Do not replace the code in a running query. Adding complete coverage or a baseline registry also changes the query contract and requires a separately verified deployment.

The current reader certificate recorded in the December 12 evidence expires December 13 at 01:24:50 EST. Fresh data, live calibration and approved methodology remain independent gates; a completed polling cycle does not establish those conditions.

## Evidence included with the branch

Small sanitized QA/readiness and compression receipts are in `docs/parsing-scoring/evidence/`. Full logs, code archives and tables stay in excluded local `artifacts/` or their documented private HDFS locations. Readers need access to those HDFS paths separately; pushing code does not change data permissions.
