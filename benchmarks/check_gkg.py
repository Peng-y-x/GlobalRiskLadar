"""Verify the shared parser against every retained GKG record before timing W3."""
from concurrent.futures import ProcessPoolExecutor
from hashlib import sha256
import json
from pathlib import Path
import sys
import time

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from grr.transform.derived_gkg_json import render


def inspect_file(path):
    columns = ['accepted', 'typed_json', 'observation_id', '_grr_gkg_json_sha256', 'gkg_assignments']
    valid = rejected = 0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=128, columns=columns):
        for row in batch.to_pylist():
            if not row['accepted']:
                rejected += 1
                continue
            parsed = render(True, row['typed_json'], row['observation_id'], str(ROOT))
            if sha256(parsed.encode()).digest() != row['_grr_gkg_json_sha256']:
                raise ValueError('Derived GKG JSON hash mismatch')
            places = json.loads(parsed)['locations']['locations']
            regions = {(r['region_kind'], r['region_id']) for place in places
                       if place['preferred_source'] for r in place['regions']}
            stored = [(r['region_kind'], r['region_id']) for r in row['gkg_assignments']]
            if sorted(regions) != sorted(stored):
                raise ValueError('GKG assignment mismatch')
            valid += 1
    return valid, rejected


if __name__ == '__main__':
    start = time.perf_counter()
    paths = sorted((ROOT / 'data/local/p4-16692/data/gkg').glob('*.parquet'))
    with ProcessPoolExecutor(max_workers=4) as pool:
        counts = list(pool.map(inspect_file, paths))
    totals = tuple(map(sum, zip(*counts)))
    if totals != (151243, 4):
        raise ValueError(totals)
    print(json.dumps(dict(verified=totals[0], rejected=totals[1], seconds=time.perf_counter()-start)))
