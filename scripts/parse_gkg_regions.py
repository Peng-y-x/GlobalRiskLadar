"""B05 bounded GKG reference packet; separate from the immutable B04 release."""
import argparse
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from grr.transform.as_of import canonical,digest
from grr.transform.gkg_regions import build_snapshot,load_resources
from grr.transform.silver_store import sha,verify_release,read_table
from grr.transform.silver_schema import logical

DATASETS=('article_observations','articles','article_regions','region_coverage')
CONTRACT='contracts/parsing-scoring/gkg_association_snapshot.schema.json'


def read_json(path):
    if path.stat().st_size>256*1024*1024:raise ValueError('Bounded packet byte limit exceeded')
    return json.loads(path.read_text(encoding='utf-8'))


def read_rows(path):
    if path.stat().st_size>256*1024*1024:raise ValueError('Bounded source byte limit exceeded')
    rows=[json.loads(line) for line in path.read_text(encoding='utf-8').splitlines()]
    if len(rows)>10000:raise ValueError('Bounded GKG source row limit exceeded')
    return rows


def validate(snapshot,root=ROOT):
    from jsonschema import Draft202012Validator,FormatChecker
    schema=read_json(root/CONTRACT)
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema,format_checker=FormatChecker()).validate(snapshot)
    for dataset,key in (('article_observations','observation_id'),('articles','document_id'),('article_regions','association_id')):
        if len({row[key] for row in snapshot[dataset]})!=len(snapshot[dataset]):raise ValueError('Duplicate '+key)
    for row in snapshot['region_coverage']:
        if row['numerator'] is not None and not 0<=row['numerator']<=row['denominator']<=row['region_article_count']:
            raise ValueError('Invalid theme denominator bounds')


def code_hashes():
    names=['scripts/parse_gkg_regions.py','src/grr/transform/gkg_regions.py',CONTRACT]
    names += [str(p.relative_to(ROOT)).replace('\\','/') for folder in ('src','configs/gkg','configs/geo')
              for p in (ROOT/folder).rglob('*') if p.is_file() and '__pycache__' not in p.parts]
    return {name:sha(ROOT/name) for name in sorted(set(names))}


def verify(directory):
    manifest=read_json(directory/'run_manifest.json')
    if manifest['status']!='B05_PRIVATE_REFERENCE_COMPLETE':raise ValueError('Incomplete B05 packet')
    names={name+'.jsonl' for name in DATASETS}|{'source.jsonl','snapshot.json','dictionary.json','policy.json','source_lineage.json'}
    if set(manifest['output_files_sha256'])!=names:raise ValueError('Unexpected B05 file inventory')
    if {p.name for p in directory.iterdir()}!=names|{'run_manifest.json'}:raise ValueError('Unlisted B05 packet file')
    for name,expected in manifest['output_files_sha256'].items():
        if sha(directory/name)!=expected:raise ValueError('B05 output digest mismatch: '+name)
    if manifest['code_config_schema_sha256']!=code_hashes():raise ValueError('B05 implementation/resources differ from recorded state')
    resources=load_resources(ROOT)
    if read_json(directory/'policy.json')!=resources[0]:raise ValueError('GKG policy mismatch')
    source=read_rows(directory/'source.jsonl');dictionary=read_json(directory/'dictionary.json')
    snapshot=read_json(directory/'snapshot.json');context=snapshot['context']
    if dictionary['status']!='fixture_only' and dictionary!=resources[1]:raise ValueError('Unreviewed real dictionary')
    expected=build_snapshot(source,start=context['start'],end=context['end'],cutoff=context['cutoff'],
        data_mode=context['data_mode'],resources=resources,dictionary_override=dictionary)
    if expected!=snapshot or snapshot['snapshot_id']!=manifest['snapshot_id']:raise ValueError('B05 persisted reconstruction mismatch')
    validate(snapshot)
    for name in DATASETS:
        if read_rows(directory/(name+'.jsonl'))!=snapshot[name]:raise ValueError('B05 dataset mismatch: '+name)
    return dict(status='B05_READBACK_OK',snapshot_id=snapshot['snapshot_id'],json_schema_validated=True,
                counts=snapshot['counts'],theme_dictionary_status=context['theme_dictionary_status'],scoring_enabled=False)


def run(args):
    if args.verify:return verify(args.verify)
    if args.output is None or not all((args.start,args.end,args.cutoff)):raise ValueError('Output and explicit UTC window/cutoff required')
    resources=load_resources(ROOT)
    if args.silver_release:
        receipt=verify_release(args.silver_release)
        manifest=read_json(args.silver_release/'release.json')
        entry=next(row for row in manifest['outputs'] if row['dataset']=='gkg_articles')
        source=[logical(row['source_record']) for row in read_table(args.silver_release,entry)]
        mode=manifest['data_mode']
        lineage=dict(kind='private_silver',release_id=manifest['release_id'],manifest_sha256=receipt['manifest_sha256'],
                     input_release=manifest['input_release'],table='gkg_articles',table_content_sha256=entry['content_sha256'])
    elif args.fixture_jsonl:
        source=read_rows(args.fixture_jsonl);mode='fixture'
        if any(row['data_mode']!='fixture' for row in source):raise ValueError('Fixture input contains nonfixture records')
        lineage=dict(kind='synthetic_fixture',input_file_sha256=sha(args.fixture_jsonl))
    else:raise ValueError('Silver release or fixture JSONL required')
    if len(source)>10000:raise ValueError('Bounded GKG source row limit exceeded')
    dictionary=read_json(ROOT/'configs/gkg/theme_dictionary.fixture.json') if args.fixture_dictionary else resources[1]
    result=build_snapshot(source,start=args.start,end=args.end,cutoff=args.cutoff,data_mode=mode,
                          resources=resources,dictionary_override=dictionary)
    validate(result)
    args.output.mkdir(parents=True,exist_ok=False)
    for name,value in (('snapshot',result),('dictionary',dictionary),('policy',resources[0]),('source_lineage',lineage)):
        (args.output/(name+'.json')).write_text(canonical(value)+'\n',encoding='utf-8')
    for name,rows in [('source',source)]+[(name,result[name]) for name in DATASETS]:
        with (args.output/(name+'.jsonl')).open('x',encoding='utf-8',newline='\n') as stream:
            for row in rows:stream.write(canonical(row)+'\n')
    manifest=dict(status='B05_PRIVATE_REFERENCE_COMPLETE',snapshot_id=result['snapshot_id'],context=result['context'],
        counts=result['counts'],code_config_schema_sha256=code_hashes(),
        output_files_sha256={p.name:sha(p) for p in sorted(args.output.iterdir())})
    (args.output/'run_manifest.json').write_text(json.dumps(manifest,indent=2)+'\n',encoding='utf-8')
    return dict(status=manifest['status'],snapshot_id=result['snapshot_id'],counts=result['counts'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    group=parser.add_mutually_exclusive_group()
    group.add_argument('--silver-release',type=Path);group.add_argument('--fixture-jsonl',type=Path)
    parser.add_argument('--output',type=Path);parser.add_argument('--verify',type=Path)
    parser.add_argument('--fixture-dictionary',action='store_true')
    for name in ('start','end','cutoff'):parser.add_argument('--'+name)
    try:print(json.dumps(run(parser.parse_args()),sort_keys=True));return 0
    except (ValueError,RuntimeError,OSError,KeyError) as exc:
        print('B05_FAILED '+type(exc).__name__+': '+str(exc),file=sys.stderr);return 1


if __name__=='__main__':raise SystemExit(main())
