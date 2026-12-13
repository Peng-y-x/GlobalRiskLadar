"""B08 bounded daily risk/threshold reference, with archived B07 input verification."""
import argparse
import json
import gzip
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from grr.transform.as_of import canonical,digest
from grr.transform.risk import build_reference,load_resources
from grr.transform.silver_store import sha

CONTRACT='contracts/parsing-scoring/b08_risk_snapshot.schema.json'


def read_json(path):
    if path.stat().st_size>256*1024*1024:raise ValueError('Bounded file byte limit exceeded')
    return json.loads(path.read_text(encoding='utf-8'))


def read_rows(path):
    if path.stat().st_size>256*1024*1024:raise ValueError('Bounded source byte limit exceeded')
    rows=[];total=0;limit=256*1024*1024
    opener=gzip.open if path.suffix=='.gz' else open
    with opener(path,'rb') as stream:
        while line:=stream.readline(limit-total+1):
            total+=len(line)
            if total>limit:raise ValueError('Bounded source byte limit exceeded')
            if len(rows)>=10000:raise ValueError('Bounded reference row limit exceeded')
            rows.append(json.loads(line.decode('utf-8')))
    return rows


def validate(snapshot=None,observations=None):
    from jsonschema import Draft202012Validator,FormatChecker
    schema=read_json(ROOT/CONTRACT);Draft202012Validator.check_schema(schema)
    if observations is not None:
        checker=Draft202012Validator(schema['$defs']['observation'],format_checker=FormatChecker())
        for row in observations:checker.validate(row)
    if snapshot is not None:
        Draft202012Validator(schema,format_checker=FormatChecker()).validate(snapshot)
        rows=snapshot['scores'];keys={(r['region_kind'],r['region_id'],r['feature_day'],r['variant'],r['model_version']) for r in rows}
        if len(keys)!=len(rows) or len({r['score_id'] for r in rows})!=len(rows):raise ValueError('Duplicate score key/ID')
        for row in rows:
            if row['threshold_valid_days']!=len(row['threshold_history_days']) or row['threshold_valid_days']+row['threshold_ineligible_days']+row['threshold_missing_calendar_days']!=365:
                raise ValueError('Threshold counts do not reconcile')
            if any(not row['threshold_history_start']<=day<row['feature_day'] for day in row['threshold_history_days']):raise ValueError('Non-prior threshold history')
            if row['score'] is not None and (row['missing_components'] or row['u'] is None):raise ValueError('Score silently omitted required components')


def code_hashes():
    names=['scripts/build_risk_scores.py',CONTRACT]
    for folder in ('src','configs/model','configs/geo'):
        names += [str(p.relative_to(ROOT)).replace('\\','/') for p in (ROOT/folder).rglob('*') if p.is_file() and '__pycache__' not in p.parts]
    return {name:sha(ROOT/name) for name in sorted(set(names))}


def baseline_input(packet,archive):
    manifest=read_json(packet/'run_manifest.json')
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        with zipfile.ZipFile(archive) as bundle:
            if sum(item.file_size for item in bundle.infolist())>64*1024*1024:raise ValueError('Oversized code archive')
            for name in bundle.namelist():
                if not (root/name).resolve().is_relative_to(root.resolve()):raise ValueError('Unsafe archived code path')
            bundle.extractall(root)
        for name,expected in manifest['code_config_schema_sha256'].items():
            if sha(root/name)!=expected:raise ValueError('B07 producer code differs from archive')
        check=subprocess.run([sys.executable,str(root/'scripts/build_baselines.py'),'--verify',str(packet.resolve())],capture_output=True,text=True)
        if check.returncode:raise ValueError('B07 source rejected: '+check.stderr.strip())
        receipt=json.loads(check.stdout)
        if receipt['status']!='B07_READBACK_OK':raise ValueError('B07 input readback not accepted')
    sources={digest(row):row for row in read_rows(packet/'source.jsonl')}
    snapshot=read_json(packet/'snapshot.json');observations=[]
    for row in snapshot['baselines']:
        source=sources[row['source_observation_id']];feature=source['feature']
        support={name:feature[name] for name in ('event_count','document_count','severity_event_count','tone_document_count')}
        support.update(severity_document_count=source['severity_document_count'],gkg_article_count=source['gkg']['article_count'] if source['gkg'] else None)
        observations.append(dict(baseline=row,support=support))
    return observations,dict(kind='verified_B07_private_reference',manifest_sha256=sha(packet/'run_manifest.json'),
        code_archive_sha256=sha(archive),snapshot_id=snapshot['snapshot_id'],consumer_readback=receipt)


def verify(directory):
    manifest=read_json(directory/'run_manifest.json');names={'source.jsonl','snapshot.json','scores.jsonl','policy.json','source_lineage.json'}
    if manifest['status']!='B08_PRIVATE_REFERENCE_COMPLETE' or set(manifest['output_files_sha256'])!=names or {p.name for p in directory.iterdir()}!=names|{'run_manifest.json'}:
        raise ValueError('Unexpected/incomplete B08 inventory')
    for name,expected in manifest['output_files_sha256'].items():
        if sha(directory/name)!=expected:raise ValueError('B08 output digest mismatch: '+name)
    if manifest['code_config_schema_sha256']!=code_hashes():raise ValueError('B08 recorded implementation changed')
    resources=load_resources(ROOT)
    if read_json(directory/'policy.json')!=resources[0]:raise ValueError('B08 policy mismatch')
    source=read_rows(directory/'source.jsonl');snapshot=read_json(directory/'snapshot.json');context=snapshot['context']
    validate(observations=source)
    expected=build_reference(source,start=context['start'],end=context['end'],cutoff=context['cutoff'],data_mode=context['data_mode'],resources=resources)
    if expected!=snapshot or snapshot['snapshot_id']!=manifest['snapshot_id']:raise ValueError('B08 source reconstruction mismatch')
    validate(snapshot)
    if read_rows(directory/'scores.jsonl')!=snapshot['scores']:raise ValueError('B08 score dataset mismatch')
    return dict(status='B08_READBACK_OK',snapshot_id=snapshot['snapshot_id'],json_schema_validated=True,counts=snapshot['counts'],alerts_enabled=False)


def run(args):
    if args.verify:return verify(args.verify)
    if not args.output or not all((args.start,args.end,args.cutoff)):raise ValueError('Explicit output and UTC start/end/cutoff required')
    source=[];lineage=[]
    if args.baseline_packet:
        if args.fixture_jsonl or not args.baseline_code_archive:raise ValueError('B07 packets require their producer code archive')
        for path in args.baseline_packet:
            rows,origin=baseline_input(path,args.baseline_code_archive);source.extend(rows);lineage.append(origin)
        modes={row['baseline']['data_mode'] for row in source}
        if len(modes)!=1:raise ValueError('One nonempty source data mode required')
        mode=modes.pop()
    elif args.fixture_jsonl:
        source=read_rows(args.fixture_jsonl);mode='fixture'
        if any(row['baseline']['data_mode']!='fixture' for row in source):raise ValueError('Synthetic fixture contains nonfixture baseline rows')
        lineage=[dict(kind='synthetic_standardized_component_history',file_sha256=sha(args.fixture_jsonl),not_real_history=True)]
    else:raise ValueError('B07 packets or synthetic JSONL required')
    if len(source)>10000:raise ValueError('Bounded source limit exceeded')
    validate(observations=source);resources=load_resources(ROOT)
    result=build_reference(source,start=args.start,end=args.end,cutoff=args.cutoff,data_mode=mode,resources=resources)
    validate(result);args.output.mkdir(parents=True,exist_ok=False)
    for name,value in (('snapshot',result),('policy',resources[0]),('source_lineage',lineage)):
        (args.output/(name+'.json')).write_text(canonical(value)+'\n',encoding='utf-8')
    for name,rows in [('source',source),('scores',result['scores'])]:
        (args.output/(name+'.jsonl')).write_text(''.join(canonical(row)+'\n' for row in rows),encoding='utf-8')
    manifest=dict(status='B08_PRIVATE_REFERENCE_COMPLETE',snapshot_id=result['snapshot_id'],context=result['context'],counts=result['counts'],
        code_config_schema_sha256=code_hashes(),output_files_sha256={p.name:sha(p) for p in sorted(args.output.iterdir())})
    (args.output/'run_manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    return dict(status=manifest['status'],snapshot_id=result['snapshot_id'],counts=result['counts'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline-packet',type=Path,action='append');parser.add_argument('--baseline-code-archive',type=Path)
    for name in ('output','verify','fixture-jsonl'):parser.add_argument('--'+name,type=Path)
    for name in ('start','end','cutoff'):parser.add_argument('--'+name)
    try:print(json.dumps(run(parser.parse_args()),sort_keys=True));return 0
    except (ValueError,RuntimeError,OSError,KeyError) as exc:
        print('B08_FAILED '+type(exc).__name__+': '+str(exc),file=sys.stderr);return 1


if __name__=='__main__':raise SystemExit(main())
