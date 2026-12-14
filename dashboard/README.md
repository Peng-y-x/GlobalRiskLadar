# D01 · Global Risk Radar

Run the five views with synthetic inputs from this repository. After installing dependencies, the app needs no credentials, network data, external tiles or cluster.

## Start on macOS or Linux

From the repository root, use a dedicated Python 3.11 environment. On a new checkout run these commands once.

```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements-dashboard.txt
.venv/bin/python -m pip check
```

Start the app and open [127.0.0.1:8501](http://127.0.0.1:8501).

```bash
bash dashboard/run.sh
```

The first page load builds the fixture. Refreshing reuses the same release. Restart after changing upstream fixture code or inputs. Use `PORT=8502 bash dashboard/run.sh` if needed. Stop with Ctrl+C.

## Walkthrough and evidence

The screenshots below were captured in Chrome on macOS for synthetic release `d01-fixture-v1-928425a106`. The suffix hashes logical fixture rows, including floating-point geometry, and can vary across platforms.

| View | What to check |
| --- | --- |
| [Trends](screenshots/trends.png) | Start with March 1–31, 2024 UTC. The port peaks at 95 on March 15. The alert becomes available March 16 at 00:15 UTC. Traffic falls to zero on March 25–29. Onset is March 27, confirmed March 29. The synthetic match has 11 days of lead. Expand the daily observations for exact values. |
| [H3 heatmap](screenshots/map.png) | The last selected day sets the map. End on March 15 for a high score. Switch to Pacific dateline for 52 missing cells and one eligible cell. The map uses local H3 polygons around each synthetic asset. The table works without geometry. |
| [Asset ranking](screenshots/ranking.png) | At March 31 the port has 41 of 41 cells. The chokepoint has 1 of 53 and stays unranked. Open either trend. Choose Chokepoint and Eligible only to exercise the empty state. |
| [Drivers](screenshots/drivers.png) | Switch between Core and Core + GKG, then select Germany to see missing persistence and the withheld score. These independent B08 country examples are for November 28, 2026. The asset fixture contains no component attribution. |
| [Alert feed](screenshots/feed.png) | One matched port episode appears. It closed March 17. Open the trend or filter to March 15 only to verify the alert is excluded before availability. |

Ranges are inclusive. Eligibility filters assets on the final day. The feed uses the first available UTC date per episode. Matches and closures use full retrospective follow-up. July 3 demonstrates missing traffic, distinct from observed zero. Display names derive from fixture coordinates. No view reports actual port conditions or model performance.

## Verify

```bash
.venv/bin/python -B -m unittest discover -s tests/dashboard -v
```

The suite checks the reader, selection bounds, ties, nulls, support, stale and provisional states, episode deduplication, missing geometry, both driver variants and Streamlit navigation. In Chrome, check the chart and map images render, change the filters and follow both kinds of trend links.

## Data boundary

[Fixture generation](../src/grr/serving/fixtures.py) calls the existing validation fixture and runner in a temporary directory and scores the compressed B08 fixture with the reference model. It stores compact tables as in-memory Parquet. The [reader](../src/grr/serving/reader.py) caches bounded selections by release and filter. The only available asset variant is `fixture_core`. The independent B08 variants have no formal alerts. All dates are UTC and the traffic scale is specific to the fixture's 0–100 counts.

The dashboard uses the H3 version required by the B08 geography policy (4.5.1). Keep Person 3's standalone 4.3.1 environment separate. Local comparison of the two validation runs found cell and exposure numeric differences below 1e-10, with identical labels, alerts, matches and evaluation files.

This ticket does not publish a shared release, read PostgreSQL or load private historical records. Publication and real serving adapters belong to D02 and D03.

## D03 · Published snapshots

Install the serving dependencies in the same Python 3.11 environment. Docker is required only for the disposable integration test.

```bash
.venv/bin/python -m pip install -r requirements-serving.txt
.venv/bin/python tests/serving/adapters_drill.py
```

This command generates two synthetic D02 bundles under outputs/d02, uses an isolated PostgreSQL 16 instance, then shuts it down to test offline recovery. It never calls the shared server.

### Offline launch

Choose one trusted release folder explicitly. This example reuses or creates the same drill-A snapshot.

```bash
bundle=$(PYTHONPATH=src .venv/bin/python -m grr.serving.publication export outputs/d02 --code-version drill-A) &&
GRR_BACKEND=parquet GRR_OFFLINE_BUNDLE="$bundle" bash dashboard/run.sh
```

### PostgreSQL launch

The database owner must first apply [migration 003 and publish a compatible snapshot](../migrations/README.md). Use a separate read-only login with grr_reader privileges. Set GRR_READER_DSN privately in the shell. The app does not use the publisher DSN. On the course cluster the socket is local to the master. No shared connection is configured by this code.

```bash
GRR_BACKEND=postgres GRR_OFFLINE_BUNDLE="$bundle" bash dashboard/run.sh
```

Every interaction reads the validated dashboard pointer once in a read-only transaction. All subsequent queries bind that release ID. The UI caches results by backend, release, variant and selection for up to five minutes. If the database becomes unavailable the app restarts the page on the explicitly configured Parquet snapshot, warns about staleness and retries PostgreSQL on the next interaction. With no configured snapshot it stops with a message. Verified offline bytes are pinned in memory until restart or cache eviction. Use the provenance expander to check the full release ID.

### Contract and verification

Both readers support dashboard.v1 compact daily fixture releases, bounded to the evaluation year and 50,000 returned rows per table query. The SQL reader filters JSONB payloads by typed parameters. The offline reader checks the D02 manifest, counts, keys and both file and logical hashes. Only load trusted local bundles. No automatic selection of the newest directory occurs.

The trend expander shows distance-weighted cell contributions, including the denominator in the method description. Daily observations carry UTC source availability. Drivers show B07 baseline identifiers and definitions for the independent B08 examples. Intraday data and private historical exports are outside this fixture contract.

On December 13, 2026, PostgreSQL 16.16 and Parquet returned identical results for 16 combinations of date window, asset type and eligibility plus both driver variants. The drill pinned A across publication of B and resolved B on the next request. All five Streamlit views passed in each mode, including forced database outage. Success ends with D03_OK.

## Local PostgreSQL with real historical exports

Use Docker Desktop, Python 3.11 and the private verified archives. By default the launcher reads
`~/Downloads/grr-march25-scores.tar.gz` and
`~/Downloads/GRR_Person3_Core_Retrospective_Dashboard_Handoff.zip`.
Override the paths with GRR_HISTORICAL_ARCHIVE and GRR_VALIDATION_ARCHIVE.

```bash
.venv/bin/python -m pip install -r requirements-serving.txt
.venv/bin/python dashboard/local_history.py --test
.venv/bin/python dashboard/local_history.py
```

Open [the historical PostgreSQL dashboard](http://127.0.0.1:8504/). Set PORT to change the Streamlit port.
Stop with Ctrl+C. The launcher stops its disposable PostgreSQL 16 container and each launch rebuilds it from the two archives. Keep the source files private.

The launcher uses a random loopback database port and creates a SELECT-only reader. The importer verifies both sources, copies 62,239 records into a separate retrospective schema, verifies their combined SHA-256 on readback and switches the snapshot pointer in the same transaction. The dashboard checks that pointer every 30 seconds while open. Each new release is verified before display. If a check fails, a previously loaded snapshot is labeled stale or the page reports unavailability. Refresh now retries immediately.

Regional results cover March 25, 2024. Asset results cover the 2024 Core retrospective. No current Kafka data enters this snapshot. The local schema is separate from the D02 fixture migration. Do not point this launcher at a shared database. A future live publisher needs an explicit live score and asset contract and separate source timestamps.

### Explore calibration sensitivity

Keep Person 3's `GRR_Person3_Calibration_300_to_60_Dashboard_Handoff.zip` in Downloads or set
`GRR_SENSITIVITY_ARCHIVE` to its private path. Both the historical file backend and the PostgreSQL dashboard
offer **Calibration sensitivity** when the archive is available. The view verifies the archive and reads the
selected configuration on demand. Core with 300 valid prior days is the primary experiment. The other
configurations present retrospective sensitivity results, and formal alerts are disabled. See the
[merged calibration handoff](../reports/person3/calibration-sensitivity/README.md).
