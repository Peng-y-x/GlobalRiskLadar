"""Read standard JSONL tables from a selected dashboard partition. No dependencies."""
import json
from pathlib import Path

def load_config(root, variant='core', min_prior_days=300):
    root=Path(root)
    catalog=json.loads((root/'catalog.json').read_text())
    matches=[p for p in catalog['partitions'] if p['variant']==variant and p['min_prior_days']==min_prior_days]
    if len(matches)!=1:raise ValueError('Unknown configuration')
    folder=root/matches[0]['path']
    manifest=json.loads((folder/'manifest.json').read_text())
    if manifest['formal_alerts_enabled']:raise ValueError('Unexpected formal alerts')
    result={}
    for name,n in manifest['row_counts'].items():
        with (folder/name).open() as f:
            rows=[json.loads(line) for line in f if line.strip()]
        if len(rows)!=n:raise ValueError(f'Row count mismatch: {name}')
        result[name.removesuffix('.jsonl')]=rows
    result['manifest']=manifest
    result['summary']=json.loads((folder/'summary.json').read_text())
    return result
