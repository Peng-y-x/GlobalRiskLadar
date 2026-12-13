"""Build and independently reread a bounded private B06 daily reference packet."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from grr.transform.as_of import canonical
from grr.transform.daily_features import build_reference,load_resources
from grr.transform.silver_store import sha,verify_release,read_table
from grr.transform.silver_schema import logical

DATASETS=('features','event_support','document_support')
CONTRACT='contracts/parsing-scoring/b06_daily_snapshot.schema.json'


def read_json(path):
    if path.stat().st_size>256*1024*1024:raise ValueError('Bounded packet byte limit exceeded')
    return json.loads(path.read_text(encoding='utf-8'))


def read_rows(path,maximum=20000):
    if path.stat().st_size>256*1024*1024:raise ValueError('Bounded source byte limit exceeded')
    rows=[]
    with path.open(encoding='utf-8') as stream:
        for line in stream:
            if len(rows)>=maximum:raise ValueError('Bounded source row limit exceeded')
            rows.append(json.loads(line))
    return rows


def validate(result,root=ROOT):
    from jsonschema import Draft202012Validator,FormatChecker
    schema=read_json(root/CONTRACT);Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema,format_checker=FormatChecker()).validate(result)
    keys=[(r['region_kind'],r['region_id'],r['feature_day']) for r in result['features']]
    if len(set(keys))!=len(keys):raise ValueError('Duplicate region/day')
    if len({r['feature_id'] for r in result['features']})!=len(keys):raise ValueError('Duplicate feature ID')
    for row in result['features']:
        if not (row['conflict_event_count']<=row['event_count'] and row['tone_document_count']<=row['document_count']<=row['event_document_count']
                and row['severity_denominator']<=row['event_document_count']):raise ValueError('Feature support bound failed')


def code_hashes():
    names=['scripts/build_daily_features.py',CONTRACT]
    for folder in ('src','configs/model','configs/geo'):
        names += [str(p.relative_to(ROOT)).replace('\\','/') for p in (ROOT/folder).rglob('*') if p.is_file() and '__pycache__' not in p.parts]
    return {name:sha(ROOT/name) for name in sorted(set(names))}


def verify(directory):
    manifest=read_json(directory/'run_manifest.json')
    if manifest['status']!='B06_PRIVATE_REFERENCE_COMPLETE':raise ValueError('Incomplete B06 packet')
    names={n+'.jsonl' for n in DATASETS}|{'source_events.jsonl','source_mentions.jsonl','snapshot.json','policy.json','source_lineage.json'}
    if set(manifest['output_files_sha256'])!=names or {p.name for p in directory.iterdir()}!=names|{'run_manifest.json'}:
        raise ValueError('Unexpected B06 packet inventory')
    for name,expected in manifest['output_files_sha256'].items():
        if sha(directory/name)!=expected:raise ValueError('B06 output digest mismatch: '+name)
    if manifest['code_config_schema_sha256']!=code_hashes():raise ValueError('B06 recorded implementation/resources changed')
    resources=load_resources(ROOT)
    if read_json(directory/'policy.json')!=resources[0]:raise ValueError('B06 policy mismatch')
    snapshot=read_json(directory/'snapshot.json');context=snapshot['context']
    events=read_rows(directory/'source_events.jsonl');mentions=read_rows(directory/'source_mentions.jsonl')
    expected=build_reference(events,mentions,start=context['start'],end=context['end'],cutoff=context['cutoff'],data_mode=context['data_mode'],
        resources=resources,coverage=context['coverage'],requested_regions=context['requested_regions'])
    if snapshot!=expected or snapshot['snapshot_id']!=manifest['snapshot_id']:raise ValueError('B06 persisted source reconstruction failed')
    validate(snapshot)
    for name in DATASETS:
        if read_rows(directory/(name+'.jsonl'))!=snapshot[name]:raise ValueError('B06 dataset mismatch: '+name)
    return dict(status='B06_READBACK_OK',snapshot_id=snapshot['snapshot_id'],json_schema_validated=True,counts=snapshot['counts'],
                methodology_status='draft_not_frozen',scoring_enabled=False)


def run(args):
    if args.verify:return verify(args.verify)
    if args.output is None or not all((args.start,args.end,args.cutoff)):raise ValueError('Explicit output/start/end/cutoff required')
    resources=load_resources(ROOT)
    if args.silver_release:
        if args.fixture_coverage:raise ValueError('Synthetic coverage cannot override real Silver coverage')
        receipt=verify_release(args.silver_release);manifest=read_json(args.silver_release/'release.json')
        tables={entry['dataset']:entry for entry in manifest['outputs']}
        events=[logical(r['source_record']) for r in read_table(args.silver_release,tables['events'])]
        mentions=[logical(r['source_record']) for r in read_table(args.silver_release,tables['mentions'])]
        coverage=dict(intervals=[dict(start=manifest['coverage_start'],end=manifest['coverage_end_exclusive'])],
            evidence='B04 immutable manifest '+receipt['manifest_sha256'],complete_claim_allowed=manifest['data_complete'])
        mode=manifest['data_mode'];lineage=dict(kind='private_silver',release_id=manifest['release_id'],
            manifest_sha256=receipt['manifest_sha256'],input_release=manifest['input_release'],
            source_table_content_sha256={name:tables[name]['content_sha256'] for name in ('events','mentions')})
    elif args.fixture_directory:
        if args.fixture_coverage is None:raise ValueError('Synthetic fixture requires explicit coverage JSON')
        events=read_rows(args.fixture_directory/'events.jsonl');mentions=read_rows(args.fixture_directory/'mentions.jsonl')
        if any(row['data_mode']!='fixture' for row in events+mentions):raise ValueError('Fixture directory contains nonfixture records')
        mode='fixture';coverage=read_json(args.fixture_coverage)
        lineage=dict(kind='synthetic_fixture',files_sha256={name:sha(args.fixture_directory/(name+'.jsonl')) for name in ('events','mentions')})
    else:raise ValueError('Silver release or fixture directory required')
    if len(events)+len(mentions)>10000:raise ValueError('Bounded B06 source limit exceeded')
    result=build_reference(events,mentions,start=args.start,end=args.end,cutoff=args.cutoff,data_mode=mode,resources=resources,coverage=coverage)
    validate(result)
    args.output.mkdir(parents=True,exist_ok=False)
    for name,value in (('snapshot',result),('policy',resources[0]),('source_lineage',lineage)):
        (args.output/(name+'.json')).write_text(canonical(value)+'\n',encoding='utf-8')
    for name,rows in [('source_events',events),('source_mentions',mentions)]+[(name,result[name]) for name in DATASETS]:
        with (args.output/(name+'.jsonl')).open('x',encoding='utf-8',newline='\n') as stream:
            for row in rows:stream.write(canonical(row)+'\n')
    manifest=dict(status='B06_PRIVATE_REFERENCE_COMPLETE',snapshot_id=result['snapshot_id'],context=result['context'],counts=result['counts'],
        code_config_schema_sha256=code_hashes(),output_files_sha256={p.name:sha(p) for p in sorted(args.output.iterdir())})
    (args.output/'run_manifest.json').write_text(json.dumps(manifest,indent=2)+'\n',encoding='utf-8')
    return dict(status=manifest['status'],snapshot_id=result['snapshot_id'],counts=result['counts'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    group=parser.add_mutually_exclusive_group();group.add_argument('--silver-release',type=Path);group.add_argument('--fixture-directory',type=Path)
    for name in ('output','verify','fixture-coverage'):parser.add_argument('--'+name,type=Path)
    for name in ('start','end','cutoff'):parser.add_argument('--'+name)
    try:print(json.dumps(run(parser.parse_args()),sort_keys=True));return 0
    except (ValueError,RuntimeError,OSError,KeyError) as exc:
        print('B06_FAILED '+type(exc).__name__+': '+str(exc),file=sys.stderr);return 1


if __name__=='__main__':raise SystemExit(main())
