"""B03 bounded ActionGeo normalization and independent-process output readback."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from grr.transform.as_of import canonical,digest
from grr.transform.geography import load_resources,normalize_snapshot,normalize_event
from select_as_of import verify as verify_b02

DATASETS=('geography','event_regions','region_documents')


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream,'sha256').hexdigest()


def rows(path):
    if path.stat().st_size>256*1024*1024:
        raise ValueError('Bounded geography input byte limit exceeded')
    with path.open(encoding='utf-8') as stream:
        result=[]
        for line in stream:
            if len(result)>=20000:
                raise ValueError('Bounded geography output row limit exceeded')
            result.append(json.loads(line))
        return result


def source_snapshot(directory,schemas=None):
    verify_b02(directory,schemas)
    path=directory/'snapshot.json'
    if path.stat().st_size>256*1024*1024:
        raise ValueError('Bounded B02 snapshot byte limit exceeded')
    return json.loads(path.read_text(encoding='utf-8'))


def verify(directory,schemas=None,input_b02=None):
    manifest=json.loads((directory/'run_manifest.json').read_text(encoding='utf-8'))
    if manifest['status']!='B03_REFERENCE_COMPLETE_NOT_SILVER_PUBLICATION':
        raise ValueError('No complete B03 reference manifest')
    names={name+'.jsonl' for name in DATASETS}|{'snapshot.json','policy.json','crosswalk.json'}
    if set(manifest['output_files_sha256'])!=names:
        raise ValueError('Unexpected geography output inventory')
    for name,expected in manifest['output_files_sha256'].items():
        if sha(directory/name)!=expected:
            raise ValueError('Geography output digest mismatch: '+name)
    policy,crosswalk=load_resources()
    if json.loads((directory/'policy.json').read_text())!=policy or json.loads((directory/'crosswalk.json').read_text(encoding='utf-8'))!=crosswalk:
        raise ValueError('Output geography resources differ from pinned resources')
    origin=input_b02 or Path(manifest['input_b02_directory'])
    if sha(origin/'snapshot.json')!=manifest['input_b02_snapshot_file_sha256']:
        raise ValueError('B02 snapshot digest differs from declared input')
    source=source_snapshot(origin,schemas)
    snapshot=json.loads((directory/'snapshot.json').read_text(encoding='utf-8'))
    expected=normalize_snapshot(source,policy,crosswalk)
    if snapshot!=expected or snapshot['snapshot_id']!=manifest['snapshot_id']:
        raise ValueError('Geography readback differs from selected source/version/policy')
    for name in DATASETS:
        if rows(directory/(name+'.jsonl'))!=snapshot[name]:
            raise ValueError('Geography dataset differs from the complete snapshot: '+name)
    assignments=snapshot['event_regions']
    keys={(r['event_key'],r['region_kind'],r['region_id']) for r in assignments}
    if len(keys)!=len(assignments) or any(r['region_key']!=r['region_kind']+':'+r['region_id'] for r in assignments):
        raise ValueError('Duplicate or non-namespaced region key')
    if len({r['geo_record_id'] for r in snapshot['geography']})!=len(snapshot['geography']):
        raise ValueError('Duplicate geography source/version key')
    if schemas is not None:
        from jsonschema import Draft202012Validator,FormatChecker
        validators={}
        for dataset,filename in (('geography','event_geography.schema.json'),('event_regions','event_regions.schema.json')):
            schema=json.loads((schemas/filename).read_text())
            Draft202012Validator.check_schema(schema)
            validators[dataset]=Draft202012Validator(schema,format_checker=FormatChecker())
        region=json.loads((schemas/'b02_snapshot.schema.json').read_text())['$defs']['region_document']
        validators['region_documents']=Draft202012Validator(region,format_checker=FormatChecker())
        for name in DATASETS:
            for row in snapshot[name]:
                validators[name].validate(row)
    return dict(status='B03_READBACK_OK',snapshot_id=snapshot['snapshot_id'],json_schema_validated=schemas is not None,
        counts=snapshot['counts'],person3_shared_site_check='pending')


def run(args):
    if args.verify is not None:
        return verify(args.verify,args.schemas,args.input_b02)
    if args.input_b02 is None or args.output is None:
        raise ValueError('input-b02 and output are required')
    policy,crosswalk=load_resources()
    source=source_snapshot(args.input_b02,args.schemas)
    if len(source['events'])>10000:
        raise ValueError('Bounded geography event limit exceeded')
    result=normalize_snapshot(source,policy,crosswalk)
    args.output.mkdir(parents=True,exist_ok=False)
    for name,value in (('snapshot',result),('policy',policy),('crosswalk',crosswalk)):
        (args.output/(name+'.json')).write_text(canonical(value)+'\n',encoding='utf-8')
    for name in DATASETS:
        with (args.output/(name+'.jsonl')).open('w',encoding='utf-8',newline='\n') as stream:
            for row in result[name]:
                stream.write(canonical(row)+'\n')
    manifest=dict(status='B03_REFERENCE_COMPLETE_NOT_SILVER_PUBLICATION',snapshot_id=result['snapshot_id'],
        context=result['context'],counts=result['counts'],input_b02_directory=str(args.input_b02.resolve()),
        input_b02_snapshot_file_sha256=sha(args.input_b02/'snapshot.json'),
        input_b02_manifest_sha256=sha(args.input_b02/'run_manifest.json'),
        code_sha256={name:sha(ROOT/name) for name in ('src/grr/transform/geography.py','scripts/normalize_geography.py')},
        output_files_sha256={p.name:sha(p) for p in sorted(args.output.iterdir())})
    (args.output/'run_manifest.json').write_text(json.dumps(manifest,indent=2)+'\n',encoding='utf-8')
    return dict(status=manifest['status'],snapshot_id=result['snapshot_id'],counts=result['counts'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('input-b02','output','verify','schemas'):
        parser.add_argument('--'+name,type=Path)
    try:
        print(json.dumps(run(parser.parse_args()),sort_keys=True))
    except (ValueError,RuntimeError,OSError,KeyError) as exc:
        print('B03_FAILED '+type(exc).__name__+': '+str(exc),file=sys.stderr)
        return 1
    return 0


if __name__=='__main__':
    raise SystemExit(main())
