# B03: country and precision normalization

Implementation and local verification are complete. Geography remains **draft**:
Person 3 has not confirmed resolution 4 or supplied shared site fixtures. No explicit
country exception or disputed-code remapping has been approved or applied. No B03
Dataproc execution, canonical Silver publication, commit, push, or PR is claimed.

## Source and version contract

GDELT geographic country fields use FIPS, whereas actor country codes use another
scheme. See [GDELT data documentation](https://gdeltproject.org/data.html) and the
[Events codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf).
Only `ActionGeo` fields drive B03. Actor nationality and actor locations never fill
missing action geography.

The pinned [GeoNames countryInfo source](https://download.geonames.org/export/dump/countryInfo.txt)
and [country-code table](https://www.geonames.org/countries/) supply direct FIPS-to-ISO
alpha-2 mappings. The full source snapshot and its SHA-256 are retained under
`configs/geo/sources/`; the crosswalk is
`configs/geo/fips-to-iso.v1.proposed.json`. It contains 246 direct mappings. For example,
`UK -> GB`, `IS -> IL`, `NI -> NG`, `NG -> NE`, `GM -> DE`, and `KS -> KR`.

The source's nonstandard `KV -> XK` candidate and retired `NT -> AN` and `YI -> CS`
candidates stay unmapped with review reasons. Missing/invalid/unknown codes retain
null mapped countries. There is no identity fallback, URL lookup, political exception,
successor-country inference, or use of the source's equivalent-FIPS alias column.
Direct source classifications of territories are preserved without boundary-based
reinterpretation. This is a current snapshot, not a date-effective historical crosswalk.
Any historical or disputed-code exception needs explicit owner review and versioning.

Attribution: GeoNames, `countryInfo.txt`, snapshot December 7, 2026, transformed into
a direct FIPS-to-ISO crosswalk with the exclusions above. GeoNames data is available
under [CC BY 4.0](https://www.geonames.org/about.html); retain its attribution when
redistributing this snapshot or derived crosswalk.

The draft geography policy, its canonical digest, crosswalk digest and input P02
methodology digest are pinned separately. Original B01 configuration, source bytes,
and previous B02/B01 artifacts are unchanged.

## Coordinates, precision and cells

- H3 is allowed only for ActionGeo types 3/4 with finite WGS84 coordinates in
  latitude [-90,90], longitude [-180,180]. Types 1/2/5 remain country-only, even
  when they provide broad centroid coordinates. Type 0/missing/invalid precision
  does not create analytical region assignments.
- Valid country support remains available when local coordinates are missing or
  invalid. Unknown countries remain visible; a separately valid local coordinate
  can still yield an H3 cell, without inferring a country.
- Zero latitude/longitude is valid. Out-of-range coordinates are not wrapped or
  clamped. Exactly +180 longitude normalizes to -180; exact poles use longitude 0.
  Original typed input coordinates are retained separately.
- Missing FeatureID is a diagnostic. It does not fabricate local precision or
  suppress an otherwise valid type 3/4 coordinate. This explicit draft choice is
  included in the Person 3 review packet.
- H3 Python **4.5.1**, C **4.5.0**, resolution **4** are enforced at runtime. H3 IDs
  are strings. H3 calls use `(latitude,longitude,resolution)` in degrees; Point
  GeoJSON uses `[longitude,latitude]`. See the [official H3 API](https://h3geo.org/docs/api/indexing/)
  and [h3-py example](https://pypi.org/project/h3/4.5.1/).

Outputs are additive geography records, selected event-region assignments and
distinct region documents; B01 records are not rewritten or relabelled as a new
Silver release. Country/cell keys include separate namespaces. B02's per-region
document tone resolution runs after region membership is established.

Exclusive primary statuses reconcile to all selected events. Missing/unknown
countries, invalid/missing coordinates and missing feature IDs are overlapping
diagnostics and must not be added to the primary status totals.

## Run and read back

The project `.venv` installs only the pinned H3 runtime and inherits the existing
validation packages. Global Python packages were not changed. On another machine,
create a virtual environment and install `requirements-geo.txt` plus the tested
validation dependency `jsonschema==4.19.1`.

```powershell
$py='.venv/Scripts/python.exe'
& $py -m unittest discover -s tests -v
& $py scripts/build_country_crosswalk.py --source configs/geo/sources/geonames-countryInfo-20261207.txt --output configs/geo/fips-to-iso.v1.proposed.json --check
& $py scripts/normalize_geography.py --input-b02 artifacts/b02/pilot-20261207 --output artifacts/b03/pilot-20261207 --schemas contracts/parsing-scoring
& $py scripts/normalize_geography.py --verify artifacts/b03/pilot-20261207 --schemas contracts/parsing-scoring
```

Use a fresh output directory to repeat a delivered run. Linux uses `.venv/bin/python`.
If moving outputs, provide `--input-b02 NEW_PATH` to the readback command. It checks
the declared B02 source snapshot hash before recomputing output semantics, verifying
file hashes, region uniqueness, and schemas. All runtime crosswalk reads are offline.

## Fixtures and review handoff

`tests/fixtures/b03/` contains 15 clearly synthetic cases, typed input rows, an empty
Mention file and independent expected results. Cases include broad/local/missing
precision, unknown/retired/nonstandard codes, invalid/missing/zero coordinates,
poles, the antimeridian and missing FeatureID. The official San Francisco H3
resolution-9 reference maps to expected parent `8428309ffffffff` at resolution 4;
a second official 45N/40E example has parent `822d57fffffffff` at resolution 2.
These are reproducible library checks, not Person 3 shared-site acceptance.

Person 3 should review resolution/conventions, missing FeatureID behavior, crosswalk
exceptions and agreed site examples. B04 may develop private draft persistence;
final shared geography/Silver publication remains gated on the relevant reviews.

## Observed verification

All **72 tests passed**, including 20 B03 checks. The installed project environment
repeated the full suite. A separate process reopened the real and synthetic outputs
and validated input/output hashes, source selection, H3 semantics and JSON schemas.
The pinned crosswalk regenerated identically from its saved source. Independent
precision/country counts and a distinct region/document set join matched the pilot.

| Pilot classification | Events |
|---|---:|
| Local, H3 eligible | 146 |
| Country-only support | 86 |
| Missing action location | 4 |
| Total | 236 |

The pilot has 232 country assignments over 20 countries, 146 cell assignments over
33 cells, and 120 distinct region/document rows. There are no unmapped nonempty
source-country codes and no invalid coordinates. The same four missing-location
rows also lack country, coordinates and FeatureID; these diagnostics overlap.

Results: `artifacts/b03/pilot-20261207/`, `artifacts/b03/fixture-20261207/` and the
fixture's B02 parent `artifacts/b03/fixture-b02-20261207/` (Git ignored).
[Acceptance evidence](B03_ACCEPTANCE.json) records exact commands and hashes;
[Person 3 review packet](B03_COUNTRY_REVIEW.json) records the unresolved agreements.
This completes local B03 implementation and verification, with team geography
acceptance still pending.
