"""Standalone handoff: read only with the release's checksum-verified archived code.

Requires the pinned pyarrow runtime; does not require the producer's checkout or H3.
"""
import argparse
import hashlib
import json
from pathlib import Path
import sys


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('release',type=Path)
    parser.add_argument('--candidate',action='store_true',help='Internal pre-commit producer check')
    args=parser.parse_args()
    manifest_path=args.release/('candidate_release.json' if args.candidate else 'release.json')
    try:
        manifest=json.loads(manifest_path.read_text(encoding='utf-8'))
        if not args.candidate and (args.release/'_SUCCESS').read_text().strip()!=hashlib.sha256(manifest_path.read_bytes()).hexdigest():
            raise ValueError('Missing/invalid committed release marker')
        archive=args.release/'provenance/code.zip'
        receipt=manifest['files']['provenance/code.zip']
        if hashlib.sha256(archive.read_bytes()).hexdigest()!=receipt['sha256']:
            raise ValueError('Archived implementation digest mismatch')
        sys.path.insert(0,str(archive.resolve())+'/src')
        from grr.transform.silver_store import verify_release
        result=verify_release(args.release,candidate=args.candidate)
        print(json.dumps(result,sort_keys=True))
    except Exception as exc:
        print('SILVER_READ_FAILED '+type(exc).__name__+': '+str(exc),file=sys.stderr)
        return 1
    return 0


if __name__=='__main__':raise SystemExit(main())
