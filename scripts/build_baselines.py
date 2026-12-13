"""B07 bounded baseline reference packets; archived B06 input readback required."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from grr.transform.as_of import canonical
from grr.transform.baselines import build_reference,load_resources
from grr.transform.silver_store import sha

CONTRACT='contracts/parsing-scoring/b07_baseline_snapshot.schema.json'
DATASETS=('baselines','warmup')


def read_json(path):
    if path.stat().st_size>256*1024*1024:raise ValueError('Bounded packet byte limit exceeded')
    return json.loads(path.read_text(encoding='utf-8'))


def read_rows(path):
    if path.stat().st_size>256*1024*1024:raise ValueError('Bounded source byte limit exceeded')
    result=[]
    with path.open(encoding='utf-8') as stream:
        for line in stream:
            if len(result)>=10000:raise ValueError('Bounded baseline input limit exceeded')
            result.append(json.loads(line))
    return result


def validate(snapshot=None,observations=None):
    from jsonschema import Draft202012Validator,FormatChecker
    schema=read_json(ROOT/CONTRACT);Draft202012Validator.check_schema(schema)
    if observations is not None:
        checker=Draft202012Validator(schema['$defs']['observation'],format_checker=FormatChecker())
        for row in observations:checker.validate(row)
    if snapshot is not None:
        Draft202012Validator(schema,format_checker=FormatChecker()).validate(snapshot)
        rows=snapshot['baselines'];keys={(r['region_kind'],r['region_id'],r['feature_day'],r['component']) for r in rows}
        if len(keys)!=len(rows) or len({r['baseline_id'] for r in rows})!=len(rows):raise ValueError('Duplicate baseline key/ID')
        for row in rows:
            if row['valid_days']!=len(row['valid_history_days']) or row['valid_days']+row['ineligible_history_days']+row['missing_calendar_days']!=90:
                raise ValueError('Calendar history counts do not reconcile')
            if any(not row['history_start']<=d<row['history_end_exclusive'] for d in row['valid_history_days']):raise ValueError('Non-prior history date')


def code_hashes():
    names=['scripts/build_baselines.py',CONTRACT]
    for folder in ('src','configs/model','configs/geo'):
        names += [str(p.relative_to(ROOT)).replace('\\','/') for p in (ROOT/folder).rglob('*') if p.is_file() and '__pycache__' not in p.parts]
    return {name:sha(ROOT/name) for name in sorted(set(names))}


def daily_input(packet,archive):
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        with zipfile.ZipFile(archive) as bundle:
            if sum(item.file_size for item in bundle.infolist())>64*1024*1024:raise ValueError('Oversized code archive')
            for name in bundle.namelist():
                if not (root/name).resolve().is_relative_to(root.resolve()):raise ValueError('Unsafe archived path')
            bundle.extractall(root)
        manifest=read_json(packet/'run_manifest.json')
        for name,expected in manifest['code_config_schema_sha256'].items():
            if sha(root/name)!=expected:raise ValueError('B06 code archive differs from recorded producer')
        check=subprocess.run([sys.executable,str(root/'scripts/build_daily_features.py'),'--verify',str(packet.resolve())],capture_output=True,text=True)
        if check.returncode:raise ValueError('B06 input readback failed: '+check.stderr.strip())
        receipt=json.loads(check.stdout)
        if receipt['status']!='B06_READBACK_OK':raise ValueError('B06 input not accepted')
    snapshot=read_json(packet/'snapshot.json');docs={}
    for row in snapshot['event_support']:
        if row['goldstein'] is not None:docs.setdefault(row['feature_id'],set()).update(row['document_ids'])
    observations=[dict(feature=f,severity_document_count=len(docs.get(f['feature_id'],set())),gkg=None) for f in snapshot['features']]
    return observations,dict(kind='B06_verified_private_reference',packet_manifest_sha256=sha(packet/'run_manifest.json'),
        snapshot_id=snapshot['snapshot_id'],code_archive_sha256=sha(archive),consumer_readback=receipt)


def verify(directory):
    manifest=read_json(directory/'run_manifest.json')
    names={'baselines.jsonl','warmup.jsonl','source.jsonl','snapshot.json','policy.json','source_lineage.json'}
    if manifest['status']!='B07_PRIVATE_REFERENCE_COMPLETE' or set(manifest['output_files_sha256'])!=names or {p.name for p in directory.iterdir()}!=names|{'run_manifest.json'}:
        raise ValueError('Unexpected/incomplete B07 inventory')
    for name,expected in manifest['output_files_sha256'].items():
        if sha(directory/name)!=expected:raise ValueError('B07 output digest mismatch: '+name)
    if manifest['code_config_schema_sha256']!=code_hashes():raise ValueError('B07 recorded implementation changed')
    resources=load_resources(ROOT)
    if read_json(directory/'policy.json')!=resources[0]:raise ValueError('B07 policy mismatch')
    source=read_rows(directory/'source.jsonl');snapshot=read_json(directory/'snapshot.json');context=snapshot['context']
    validate(observations=source)
    expected=build_reference(source,start=context['start'],end=context['end'],cutoff=context['cutoff'],data_mode=context['data_mode'],resources=resources)
    if expected!=snapshot or snapshot['snapshot_id']!=manifest['snapshot_id']:raise ValueError('B07 reconstruction mismatch')
    validate(snapshot)
    for name in DATASETS:
        if read_rows(directory/(name+'.jsonl'))!=snapshot[name]:raise ValueError('B07 dataset mismatch: '+name)
    return dict(status='B07_READBACK_OK',snapshot_id=snapshot['snapshot_id'],json_schema_validated=True,counts=snapshot['counts'],scoring_enabled=False)


def run(args):
    if args.verify:return verify(args.verify)
    if not args.output or not all((args.start,args.end,args.cutoff)):raise ValueError('Explicit output, days and cutoff required')
    source=[];lineage=[]
    if args.daily_packet:
        if args.fixture_jsonl or not args.daily_code_archive:raise ValueError('Daily packets require their matching B06 code archive')
        for path in args.daily_packet:
            rows,origin=daily_input(path,args.daily_code_archive);source.extend(rows);lineage.append(origin)
        modes={r['feature']['data_mode'] for r in source}
        if len(modes)!=1:raise ValueError('Daily packets need one data mode and at least one feature')
        mode=modes.pop()
    elif args.fixture_jsonl:
        source=read_rows(args.fixture_jsonl);mode='fixture'
        if any(r['feature']['data_mode']!='fixture' for r in source):raise ValueError('Synthetic input contains real/replay data')
        lineage=[dict(kind='synthetic_daily_aggregate_history',sha256=sha(args.fixture_jsonl),not_real_GDELT_history=True)]
    else:raise ValueError('Verified B06 packet or fixture JSONL required')
    if len(source)>10000:raise ValueError('Bounded source limit exceeded')
    validate(observations=source);resources=load_resources(ROOT)
    result=build_reference(source,start=args.start,end=args.end,cutoff=args.cutoff,data_mode=mode,resources=resources)
    validate(result);args.output.mkdir(parents=True,exist_ok=False)
    for name,value in (('snapshot',result),('policy',resources[0]),('source_lineage',lineage)):
        (args.output/(name+'.json')).write_text(canonical(value)+'\n',encoding='utf-8')
    for name,rows in [('source',source)]+[(name,result[name]) for name in DATASETS]:
        (args.output/(name+'.jsonl')).write_text(''.join(canonical(row)+'\n' for row in rows),encoding='utf-8')
    manifest=dict(status='B07_PRIVATE_REFERENCE_COMPLETE',snapshot_id=result['snapshot_id'],context=result['context'],counts=result['counts'],
        code_config_schema_sha256=code_hashes(),output_files_sha256={p.name:sha(p) for p in sorted(args.output.iterdir())})
    (args.output/'run_manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    return dict(status=manifest['status'],snapshot_id=result['snapshot_id'],counts=result['counts'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--daily-packet',type=Path,action='append');parser.add_argument('--daily-code-archive',type=Path)
    for name in ('output','verify','fixture-jsonl'):parser.add_argument('--'+name,type=Path)
    for name in ('start','end','cutoff'):parser.add_argument('--'+name)
    try:print(json.dumps(run(parser.parse_args()),sort_keys=True));return 0
    except (ValueError,RuntimeError,OSError,KeyError) as exc:
        print('B07_FAILED '+type(exc).__name__+': '+str(exc),file=sys.stderr);return 1


if __name__=='__main__':raise SystemExit(main())
