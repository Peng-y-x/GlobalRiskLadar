# Person 3 reproducibility and integration

Local branch: person3/portwatch-validation from 9b504c2b1e2b69b0cb1bbf8fd208ff4e409f85fe. No changes to Role A. GitHub reported pull=true, push=false; patch in the handoff archive is not yet published.

Python 3.12.16, h3 4.3.1, matplotlib for charts. Commands from root:

    python -m pip install -r requirements-person3.txt
    export PYTHONPATH=src
    python -m unittest discover -s tests/person3 -v
    python -m grr.validation.fixture /tmp/grr-fixture
    python -m grr.validation.run --assets /tmp/grr-fixture/assets.jsonl --traffic /tmp/grr-fixture/traffic.jsonl --scores /tmp/grr-fixture/scores.jsonl --mode fixture --output /tmp/grr-fixture-out
    python -m grr.validation.pilot /tmp/grr-pilot2
    python -m grr.validation.cohort_snapshot /tmp/grr-cohort
    python -m grr.validation.history --ids configs/validation/history-ids.json --output /tmp/grr-history --workers 8
    python -m grr.validation.run --assets /tmp/grr-cohort/assets.jsonl --traffic /tmp/grr-history/traffic.jsonl --frozen-cohort /tmp/grr-cohort/cohort.jsonl --mode real --output /tmp/grr-real-labels
    python -m grr.validation.cases --traffic /tmp/grr-history/traffic.jsonl --output /tmp/grr-cases

Use new empty output directories. Reacquisition may produce a new revision; saved raw and normalized evidence is inside the private handoff archive evidence/ instead. Do not commit raw multi-megabyte snapshots or secrets. Full traffic snapshot for all assets was not acquired; 53 selected/descriptive assets and all daily pilot assets were checked. To generate additional history use explicit IDs and the same script.

After Person 2 publishes scores, obtain a local JSONL export conforming to contracts/person3-validation-v1.md and confirm P02 method choices with Person 2. Then run the same real command with --scores /path/to/reviewed_daily_scores.jsonl and a new --output. No score release exists in main and Dataproc personal login is not available here. Review publication cutoffs and common eligibility; variants must be furnished by Person 2. Satisfy I02 team sign-off before interpreting estimates. The tests and fixture are not performance evidence.

Evidence paths from the archive: evidence/pilot (raw pages/counts/IDs/normalized); evidence/cohort (raw ref/aggregate pages), evidence/history (raw per-asset pages with receipts and normalized traffic), evidence/real-labels (all labels and disruptions), evidence/fixture (small generated fixture outputs), reports/person3/ (compact manifests and charts). All times UTC, half-open. Source attribution: IMF PortWatch / UN Global Platform.

Optional C10 deferred because a passing core score release and method sign-off are absent. Recompute H3 radius/decay, history and exposure threshold together before comparing. D09 report and slide outline drafts are available; final team deck and benchmark figures depend on P4. P01, I02, I05 team decisions require actual team confirmation; no signatures claimed.

To apply the patch from archive root in your own clone:

    git switch main
    git pull --ff-only
    git switch -c person3/portwatch-validation
    git am /path/to/Person3_Implementation.patch

Review, resolve conflicts with the team if baseline has changed, and push only through approved workflow.
