"""Build one bounded, immutable private Silver draft from frozen B01/B02/B03 inputs."""
import argparse
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from grr.transform.silver_store import build_release


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('b01','b02','b03','output'):parser.add_argument('--'+name,type=Path,required=True)
    for name in ('release-id','run-id','base-commit'):parser.add_argument('--'+name,required=True)
    parser.add_argument('--max-rows-per-file',type=int,default=100000)
    args=parser.parse_args()
    try:
        result=build_release(b01=args.b01,b02=args.b02,b03=args.b03,output=args.output,
            release_id=args.release_id,run_id=args.run_id,root=ROOT,base_commit=args.base_commit,max_rows=args.max_rows_per_file)
        print(json.dumps(result,sort_keys=True))
    except Exception as exc:
        print('SILVER_BUILD_FAILED '+type(exc).__name__+': '+str(exc),file=sys.stderr)
        # A partial run is retained for diagnosis and has no valid final commit marker.
        return 1
    return 0


if __name__=='__main__':raise SystemExit(main())
