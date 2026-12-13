# B05 GKG parsing and article-region reference

Implementation and local pilot checks passed on December 7, 2026. B05 acceptance remains partial: theme selection, P02 methodology freeze and Person 3 geography/coverage review are pending. No real GKG risk feature is enabled, and nothing has been sent to teammates or published to Git.

## Source and layout

The input is the immutable B04 private release `grr-silver-20261128T2300Z-private-v1`, manifest SHA-256 `8140cb533e88527ef8875b9e9db98dafeab36a242288af4a41989a452f963fa6`, sourced from `gdelt-20261128T2300Z-v1`, Bronze Delta 0. The original release contains 236 Events, 906 Mentions and 424 GKG articles. B05 consumes the persisted 424 GKG source records and verifies the entire B04 release first. It does not rewrite the B04 release or claim a new Spark/HDFS B05 run.

The [GDELT 2.1 GKG codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf) specifies V1 location tuples with 7 fields, enhanced locations with 9 fields (including ADM2 and character offset), enhanced themes as `ID,offset`, and seven numeric tone components. Themes, locations and tone are parsed independently; malformed one-field content does not discard valid content in another. Original source strings and nested tokens/offsets remain available.

Nonempty V2Locations is authoritative; V1 is used only when V2 is absent. Malformed enhanced locations do not trigger a silent V1 fallback. Direct pinned FIPS-to-ISO mapping and H3 resolution 4 follow B03. Types 1/2/5 remain country-only; local types 3/4 require valid coordinates for H3. Unknown countries remain diagnosed, and an independently valid local cell may still be retained. These geography choices still need Person 3 agreement.

## Selection, coverage and themes

Source versions retain `(record_id, input_release_id, parser_version)` and operational replay references. Document identity is exact identifier qualified by source collection. Versions after the cutoff are ignored; the deterministic latest eligible observation is selected before window filtering. Deduplicate preferred location memberships to one article per region/window. Theme tokens are never multiplied by location tokens. Tone is retained independently for downstream review.

The pinned [official theme lookup](https://data.gdeltproject.org/api/v2/guides/LOOKUP-GKGTHEMES.TXT) has 59,315 unique IDs; its file SHA-256 is `9cfd25544b1c9ca705dc43633b636bdb092805ab524b45c5739a15f719a999cf`. Its counts are not weights. This is a December 7 lookup snapshot, not proof of historical first-seen taxonomy. The proposed dictionary records five candidate actual IDs with rationale and exclusions, but `approved_theme_ids` is empty. Real matches, numerator, denominator and fraction remain null with `pending_dictionary_approval`. `region_article_count` is coverage, not a calibrated risk denominator. Malformed theme sets would be excluded from the evaluable subcohort; malformed offsets alone retain valid article-level theme membership. Any owner-approved implementation must be versioned before outcomes are compared.

`theme_dictionary.fixture.json` approves two IDs only for synthetic tests. Real/replay inputs reject it. Fixture risk arithmetic is not a real signal or owner approval.

## Observed pilot

Window `[2026-11-28T23:00:00Z, 2026-11-28T23:15:00Z)`, cutoff `2026-11-28T23:14:59Z`:

| Measure | Count |
|---|---:|
| Input / selected distinct articles | 424 / 424 |
| Articles with no usable region | 98 |
| Distinct article-region associations | 1,227 |
| Country associations / distinct countries | 644 / 87 |
| Cell associations / distinct cells | 583 / 247 |
| Region/day coverage groups | 334 |
| V1 / V2 theme tokens | 9,899 / 16,163 |
| V1 / V2 location tokens | 1,329 / 3,784 |
| Preferred location tokens (including V1 fallback) | 3,785 |
| Preferred broad country-only / local-cell tokens | 2,393 / 1,392 |
| Preferred unresolved-country tokens | 3 |

Distinct associations per selected article: 2.893867924528302; per preferred location token: 0.3241743725231176. Token diagnostics can overlap and must not be summed into rejected article counts. The raw-field audit separately reconstructs exact theme unions, raw token counts, country/cell membership sets and coverage counts for this unique-document pilot; synthetic tests cover version selection. The pilot covers only one 15-minute interval, **not a complete UTC day**, and cannot support calibrated risk scores.

## Reproduce and inspect

From this project root in PowerShell:

```powershell
& .\.venv\Scripts\python.exe -m unittest discover -s tests -v
& .\.venv\Scripts\python.exe scripts/parse_gkg_regions.py --silver-release artifacts/silver/grr-silver-20261128T2300Z-private-v1 --output artifacts/b05/new-private-run --start 2026-11-28T23:00:00Z --end 2026-11-28T23:15:00Z --cutoff 2026-11-28T23:14:59Z
& .\.venv\Scripts\python.exe scripts/parse_gkg_regions.py --verify artifacts/b05/new-private-run
& .\.venv\Scripts\python.exe scripts/audit_gkg_pilot.py artifacts/b05/new-private-run
```

Output directories must be new; existing packets cannot be overwritten. The separate reader checks file inventory/hashes, recorded code/config/schema hashes, source reconstruction, full JSON Schema, unique keys and bounded denominators. It uses the recorded current project resources; this reference packet does not claim B04's portable archived-code publication guarantee. The saved real packet is `artifacts/b05/pilot-20261207-final/`; its schema is `contracts/parsing-scoring/gkg_association_snapshot.schema.json`. All outputs remain a private reference rather than canonical Silver publication. `B05_ACCEPTANCE.json` records results, commands and limitations.

## Person 3 handoff (prepared, not sent)

Read `region_coverage.jsonl` for country/cell/day and `region_article_count`; use `article_regions.jsonl` and `article_observations.jsonl` for provenance and quality. Match the same source availability window and cutoff, and treat absent regions and the 98 unlocated articles as coverage limitations. Broad/unmapped diagnostics are in the snapshot counts and location token quality. Do not substitute null risk matches with false/zero or treat this partial interval as a complete day. Review H3 resolution/precision, article denominator eligibility and candidate theme IDs before freeze. Keep core and GKG comparisons on matched eligible region/windows once scores exist. Person 3 access/acceptance and an externally shared durable release remain pending.
