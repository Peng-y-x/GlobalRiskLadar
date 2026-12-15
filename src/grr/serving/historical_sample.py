"""Verify and read the March 25 regional-score handoff."""
from datetime import date
from hashlib import sha256
from io import BytesIO
import json
import math
from pathlib import Path, PurePosixPath
import tarfile

import pyarrow.parquet as pq

from grr.transform.as_of import digest

DAY = date(2024, 3, 25)
ARCHIVE_SHA = "372df724759b394a3e5a41b348bf004d5c6ca9a705c1262aa62eee09e57090b9"
RELEASE_SHA = "b44aab0d2747640975b6712d4095253c4ec3ea93d84b88240f3c132729645757"


def load_sample(path):
    raw = Path(path).read_bytes()
    if sha256(raw).hexdigest() != ARCHIVE_SHA:
        raise ValueError("Unexpected March 25 archive checksum")
    with tarfile.open(fileobj=BytesIO(raw), mode="r:gz") as bundle:
        release = json.load(bundle.extractfile("release.json"))
        marker = json.load(bundle.extractfile("verified.json"))
        if digest(release) != RELEASE_SHA or marker["release_sha256"] != RELEASE_SHA:
            raise ValueError("Historical release provenance mismatch")
        parts = [member for member in bundle.getmembers()
                 if member.isfile() and PurePosixPath(member.name).parent == PurePosixPath("scores-2024-03-25")
                 and member.name.endswith(".parquet")]
        part, = parts
        rows = pq.read_table(BytesIO(bundle.extractfile(part).read())).to_pylist()

    expected = {("core", "cell"): (4501, 283), ("core", "country"): (221, 106),
                ("gkg", "cell"): (4501, 0), ("gkg", "country"): (221, 0)}
    groups = {key: [] for key in expected}
    keys = set()
    for row in rows:
        group = row["variant"], row["region_kind"]
        key = (*group, row["region_id"])
        score = row["score"]
        if (row["feature_day"] != DAY or key in keys or row["alerts_enabled"]
                or row["threshold"] is not None or row["methodology_status"] != "draft_not_frozen"
                or (score is not None and (not math.isfinite(score) or not 0 <= score <= 100))):
            raise ValueError("Unexpected historical score row")
        keys.add(key)
        groups[group].append(row)
    if {k: (len(v), sum(r["score"] is not None for r in v)) for k, v in groups.items()} != expected:
        raise ValueError("Export counts do not match Dataproc")
    return groups
