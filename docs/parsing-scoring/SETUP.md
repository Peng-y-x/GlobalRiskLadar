# Local setup and Dataproc use

The project is in `C:\Users\HP\Downloads\GlobalRiskLadar-Person2`, on branch `parsing-scoring`. Publishing remains on hold until approved.

## Main local environment

Use 64-bit Python 3.12 and an isolated virtual environment. Do not enable system site packages: unrelated global packages can conflict with the project's NumPy version.

```powershell
Set-Location 'C:\Users\HP\Downloads\GlobalRiskLadar-Person2'
# For a fresh checkout without an existing .venv:
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-local.txt
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -I -m unittest discover -s tests
```

The December 12 final staged-tree validation passed all 273 tests in 42.115 seconds in this isolated environment. See [review readiness](PUSH_READINESS.md) for scope and limitations. `requirements-spark.txt` describes the separate cluster runtime; Dataproc integration uses Linux Python 3.11, Spark and Delta, with its own dependencies.

## Optional upstream Bronze fixture environment

The upstream fixture requires Python 3.11, NumPy 1.26.4 and PyArrow 16.1.0. Create a separate environment so these older requirements do not overwrite the main project's dependencies:

```powershell
py -3.11 -m venv artifacts/bronze-fixture-env
.\artifacts\bronze-fixture-env\Scripts\python.exe -m pip install -r role_a/requirements-fixture.txt
.\artifacts\bronze-fixture-env\Scripts\python.exe role_a/doctor.py fixture
.\artifacts\bronze-fixture-env\Scripts\python.exe role_a/fixture.py . artifacts/bronze-fixture.parquet
.\artifacts\bronze-fixture-env\Scripts\python.exe role_a/producer_checks.py
```

The fixture contains 15 rows across three feeds. Original headerless samples are in `Role_A_Project_Files/B-fixtures/`; expected widths are 61 Events, 16 Mentions and 27 GKG fields. Preserve empty and trailing fields.

## Dataproc data and verification

Treat shared Bronze inputs as read-only. Write outputs and checkpoints only to separate directories owned by your account. Keep source versions and output versions in manifests.

The completed historical release is documented in [HISTORICAL_COMPLETION.md](HISTORICAL_COMPLETION.md) and [LIVE_COMPLETION_PROOF.md](LIVE_COMPLETION_PROOF.md). The original November pilot paths under `/tmp` are temporary and must not be assumed to remain available.

Shared Kafka access, private parser operation and checkpoint locations are in [SHARED_KAFKA.md](SHARED_KAFKA.md). Current data coverage and calibration requirements are in [LIVE_SCORING_READINESS.md](LIVE_SCORING_READINESS.md). Successful replay or retained-record tests do not establish fresh upstream delivery or calibrated live alerts.

## Source control

Commit code, contracts, configuration, deliberate small test fixtures and sanitized evidence. Exclude data tables, virtual environments, generated logs, credentials and secrets. Inspect changes before committing. Do not push or open a pull request until publication is approved.
