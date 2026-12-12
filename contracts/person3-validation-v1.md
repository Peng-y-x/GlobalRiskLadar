# Person 3 proposed downstream interchange (v1)

Status: proposed; Person 2 and 4 must confirm. UTF-8 JSON Lines; UTC dates ISO-8601; null is unknown, not zero. Data modes are real/fixture/replay and may not mix. Keep release manifest with each file. Inputs are one pinned release per source. For real inputs verify snapshot/version hashes and archive the original export.

* assets: asset_id (port:provider-id or chokepoint:provider-id), provider_id, name, kind, lat, lon (WGS84), country, snapshot_id. Chokepoints can have no assigned country. Provider IDs are preserved, lowercased only in the namespaced join key.
* traffic_daily: (asset_id, day, metric, snapshot_id) unique; value nullable, units calls/day or transits/day, quality, provenance. Absent calendar rows are unknown; no interpolation.
* cohort: asset_id, valid_days, mean_2021, rank, selected, reason. Freeze independently of scores.
* asset_cells: (asset_id, cell_id, geo_version) unique; distance_km, weight. H3 string, resolution 4.
* Person 2 score adapter: (cell_id, day, variant, model_version, vintage) unique; grain=daily, geo_version, eligible, score nullable, source_available_at UTC timestamp. Supply eligible as-published daily rows including warm-up; omit intraday rows. A preselected vintage cannot be retroactively revised for performance tuning. Upstream must attest cutoffs and region feature validity.
* exposure: asset_id, day, variant, score, threshold nullable, observed_cells, mapped_cells, observed_weight, mapped_weight, coverage, eligible, reason, contributors, source_available_at. Threshold is additional eligibility; support alone does not permit an alert.
* labels_daily: asset_id, day, q7, b90, yoy7, qualifying nullable, eligible, reason. Disruptions: asset_id, onset, confirmation, recovery, end_confirmed, decline, right_censored. Raw traffic only.
* alerts: asset_id, variant, episode_id, feature_day, alert_available_at, known_start, closed; candidates, matches and match states kept separately. Unknown start and censored alerts excluded from false-alert denominator.
* evaluation: variant, metric, numerator, denominator, estimate nullable, common_eligible_days, coverage_days. Individual and paired common-support reference rows; no formal inference until scientific review passes. Lead-time IQR recorded via q1/q3.
* manifest: data mode, input and output hashes, UTC bounds, number of selected assets and labels, score status, release version references.

P02 decisions requiring sign-off: 330 valid 2021 days; 300/365 prior eligible exposure days; nearest-rank P98; 150 km / 50 km decay; UTC next-day 00:15 retrospective schedule; 7 valid nonqualifying label days to recover; 2 valid nonalert days to close; no unreviewed causal or performance claim.
