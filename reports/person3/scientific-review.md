# I02 — local reference audit (not team sign-off)

Frozen config: configs/validation/person3-v1.json. Tests: PYTHONPATH=src python -m unittest discover -s tests/person3 -v. See fixture-tests.log for observed exit status.

* 100 passes/day, five zero days starting March 25: first strict qualifying q7 is 400/7 = 57.142857 on March 27; confirmation March 29. Brief dip does not qualify; null input gives unknown, not zero.
* Exact 30% equality is non-qualifying; leap date maps to Feb 28. Future traffic injection does not alter an earlier classification.
* H3 indexed vs brute-force centers checked at four coordinates including high latitude and antimeridian; exact match.
* Two weights 1 and 0.5 / scores 80 and 40 = 66.6667. One observed cell and low mapped weight abstain.
* Threshold prior-only, excludes d and future injected values. Equal score/threshold does not cross.
* Alert availability next day UTC, same-day onset concurrent; exact 30-day inclusive lower bound; one-to-one matching and false-alert follow-up censoring checks.
* Fixture run yields one matched disruption, one episode, 11 days lead. This is an intentional synthetic correctness example, not accuracy or measured warning performance.

Remaining scientific review: independently reproduce raw PortWatch sample and selection; validate score feature grain, geo version, release timestamps, lack of future Mentions, upstream eligibility and historical threshold data. Confirm P02 defaults before viewing real scores. P1/P2/P4 signatures not obtained. Do not report real recall/false-alert estimates until review closes and paired comparison is computed. PortWatch data can be revised; the selected current snapshot is retrospective, not a historical as-published traffic vintage.
