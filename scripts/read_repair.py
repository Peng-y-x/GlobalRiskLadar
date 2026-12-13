"""Independent CLI readback of a committed B11 reference vintage."""
import argparse
import json
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from grr.transform.repair_store import read

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('release',type=Path);a=p.parse_args()
    data=read(a.release)
    print('GRR_B11_CONSUMER_OK '+json.dumps(dict(release_id=data['manifest']['release_id'],vintage=data['manifest']['vintage'],
        manifest_sha256=data['manifest_sha256'],cells=len(data['calculation']['cells']),selected_sources=len(data['calculation']['selected_sources']),
        alerts_enabled=data['manifest']['alerts_enabled']),sort_keys=True))
