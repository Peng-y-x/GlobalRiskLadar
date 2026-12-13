# B11 late-data repair reference

Verified December 8, 2026. Status: **reference fixture verified; methodology and downstream acceptance pending**. Both vintages use the identical draft B07/B08 mathematical policy. Neither is evidence of real historical coverage or a scientifically frozen model.

Run from the project root, using the existing environment:

```powershell
.venv/Scripts/python.exe scripts/check_repair.py --output artifacts/b11/new-fixture
.venv/Scripts/python.exe scripts/read_repair.py artifacts/b11/new-fixture/b11-as-published
.venv/Scripts/python.exe scripts/read_repair.py artifacts/b11/new-fixture/b11-restated
.venv/Scripts/python.exe -m unittest discover -s tests -p test_repair.py -v
```

The output directory must be new. The reader verifies the commit marker and every declared file hash before exposing cells and selected source versions. Publication uses create-only files in a fresh namespace. Do not edit a committed vintage; publish a new release. Retain all artifacts locally outside Git.

## Observed fixture

The fixture has 600 synthetic daily support-gated projections for GB. A late revision changes V and T on day 300, after the original cutoff. Targeted repair recomputed 2,042 of 9,600 cells and matched full recomputation exactly at every cell. There are 746 changed cells, including 52 later valid core thresholds. All 4,800 cells before the changed day remain identical. All original artifact bytes remained identical. Separate CLI consumers reopened both releases with 600 selected source versions and 9,600 cells each.

| Artifact | SHA-256 of release manifest |
| --- | --- |
| `artifacts/b11/fixture-20261208/b11-as-published/release.json` | `f3ecf662c78fe4ebfe3249a8a14e25b2e70740d586c96f49539096a425ee63ca` |
| `artifacts/b11/fixture-20261208/b11-restated/release.json` | `539f880241d1bb75599c11739c5a19dcfc304bc8d7203850fea186b8c060dbea` |

`verification.json` records exact counts, a changed threshold example, source revision identity and both manifest hashes. `b11-restated/diff.json` contains each changed region/date/stage, before/after values and reason. `repair_plan.json` contains bounded affected partitions, source old/new identities, original release ID, cutoff and plan digest. `selected_sources.json` retains lineage for all selected history, including history before the requested output start.

## Dependency graph and bounds

For changed daily eligible raw statistic on date d:

| Stage | Conservative affected dates |
| --- | --- |
| Raw feature lineage | d, all raw components retain the new source identity |
| Changed component z | d through d+90 |
| Raw persistence, if V changed | d through d+96 |
| Persistence z, if V changed | d through d+186 |
| Core/GKG score | Union of required changed standardized components |
| Prior-only threshold | Each changed score's following 365 dates; excludes that score's own date |
| Reference crossing | Union of changed scores and thresholds |
| Person 3 H3 exposure / asset thresholds / episodes | Recompute dependent partitions from the affected region scores and crossings; episode boundaries may propagate further |
| Person 4 serving | Retain old pointer until coordinated downstream acceptance, then publish one new pointer with rollback |

Thus a volume correction can affect a daily threshold as late as d+551. The plan clips to the requested end and requires the correction day to be no later than the repair cutoff. It rejects unplanned source changes, incorrect parent/new identities, omitted changed components, mixed modes, nonfinite values, policy changes and conflicting repeated revision keys. Coalesce multiple revisions into one explicit old/new pair for each region/date before planning.

`project_daily` adapts B06 feature envelopes through the existing B07 support gates. Corrections that remove eligibility must supply an explicit null-valued projection, retaining source identity. Raw records and rejected field diagnostics remain upstream; this module owns daily sufficient-statistic dependencies rather than source decoding.

## Vintage and operational limits

Restated calculations choose source versions known at the repair cutoff for the entire reconstructed history. They are retrospective estimates, not as-published forecasts. Use the preserved original vintage and its actual publication evidence for historical evaluation. Synthetic cutoff timestamps here are not proof of historical publication.

This bounded Python reference supports up to 1,501 output dates and preserves B07/B08 formulas. It is not a bulk Spark backfill launcher. Intraday corrections require a fresh dedicated B10 replay namespace over affected source windows and baseline snapshots; the live bridge deliberately stops on Bronze mutations. A correction to sources available on day d can affect rolling endpoints during d and the following day, then same-slot prior-90-day baselines and completed-day persistence dependencies. Do not reuse an old stream checkpoint to pretend those corrected outputs were originally published. Rebuild upstream daily projections and intraday snapshots before running a coordinated historical repair.

`downstream_request.json` is a prepared handoff, with Person 3, Person 4 and scientific-owner acceptance left null. No teammate message or shared serving-pointer change has been made. Their consumer/read and recomputation acceptance must be supplied by those owners.
