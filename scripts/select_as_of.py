"""Run or independently reopen a bounded local B02 snapshot from B01 JSONL."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'src'))
from grr.transform.as_of import DATASETS, POLICY, VERSION, build_snapshot, canonical, digest, instant


def file_hash(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def read_rows(path, maximum):
    if path.stat().st_size > 256 * 1024 * 1024:
        raise ValueError('Input exceeds the bounded reference reader byte limit')
    rows = []
    with path.open(encoding='utf-8') as stream:
        for line in stream:
            if len(rows) >= maximum:
                raise ValueError('Input exceeds the bounded reference reader row limit')
            rows.append(json.loads(line))
    return rows


def verify(directory, schemas=None):
    manifest = json.loads((directory/'run_manifest.json').read_text(encoding='utf-8'))
    if manifest['status'] != 'B02_REFERENCE_COMPLETE_NOT_SILVER_PUBLICATION':
        raise ValueError('No complete B02 reference manifest')
    expected_names = {name+'.jsonl' for name in DATASETS} | {'snapshot.json', 'policy.json'}
    if set(manifest['output_files_sha256']) != expected_names:
        raise ValueError('Unexpected B02 file inventory')
    for name, expected in manifest['output_files_sha256'].items():
        if file_hash(directory/name) != expected:
            raise ValueError('Output digest mismatch: '+name)
    snapshot = json.loads((directory/'snapshot.json').read_text(encoding='utf-8'))
    policy = json.loads((directory/'policy.json').read_text(encoding='utf-8'))
    if policy != POLICY or snapshot['context']['version'] != VERSION:
        raise ValueError('Unsupported B02 selection policy')
    if digest(policy) != snapshot['context']['policy_sha256']:
        raise ValueError('Selection policy digest mismatch')
    if manifest['snapshot_id'] != snapshot['snapshot_id']:
        raise ValueError('Manifest snapshot identity mismatch')
    analytical = {name:snapshot[name] for name in ('events','mentions','orphans','event_documents','documents')}
    if digest({'context':snapshot['context'], **analytical}) != snapshot['snapshot_id']:
        raise ValueError('Analytical snapshot identity mismatch')
    for name in DATASETS:
        if read_rows(directory/(name+'.jsonl'), 10000) != snapshot[name]:
            raise ValueError('Dataset differs from the complete snapshot: '+name)
    cutoff = instant(snapshot['context']['cutoff'])
    start, end = map(instant, (snapshot['context']['start'], snapshot['context']['end']))
    observations = snapshot['event_observations'] + snapshot['mention_observations']
    ids = {r['observation_id'] for r in observations}
    if len(ids) != len(observations):
        raise ValueError('Repeated source observation key')
    if any(instant(r['available_at']) > cutoff for r in observations):
        raise ValueError('Future observation entered a snapshot')
    for feed, name in (('events','event_observations'), ('mentions','mention_observations')):
        count = snapshot['counts'][feed]
        rows = snapshot[name]
        if count['unique_source_versions'] != len(rows) or count['replay_rows'] != sum(r['replay_count'] for r in rows):
            raise ValueError('Source version reconciliation failed')
        if count['input_rows'] != count['eligible_rows'] + count['after_cutoff_rows'] or count['eligible_rows'] != len(rows) + count['replay_rows']:
            raise ValueError('Input row reconciliation failed')
    if len({r['event_key'] for r in snapshot['events']}) != len(snapshot['events']):
        raise ValueError('Repeated analytical event')
    selected = {r['event_key']:r for r in snapshot['events']}
    matched, orphan = [], []
    for row in snapshot['mentions']:
        if row['observation_id'] not in ids or not start <= instant(row['available_at']) < end:
            raise ValueError('Mention outside source inventory or window')
        if row['join_status'] == 'matched':
            event = selected.get(row['event_key'])
            if event is None or event['observation_id'] != row['event_observation_id'] or row['join_reason'] is not None:
                raise ValueError('Invalid event/mention join')
            if instant(event['available_at']).date() != instant(row['available_at']).date():
                raise ValueError('Cross-day join')
            matched.append(row)
        elif row['join_status'] == 'orphan' and row['event_observation_id'] is None and row['join_reason']:
            orphan.append(row)
        else:
            raise ValueError('Unclassified window mention')
    if orphan != snapshot['orphans']:
        raise ValueError('Orphan inventory mismatch')
    pairs = {(r['event_key'],r['document_id']) for r in matched}
    if pairs != {(r['event_key'],r['document_id']) for r in snapshot['event_documents']} or len(pairs) != len(snapshot['event_documents']):
        raise ValueError('Distinct event/document reconciliation failed')
    if {r['document_id'] for r in matched} != {r['document_id'] for r in snapshot['documents']}:
        raise ValueError('Distinct document reconciliation failed')
    checks = dict(selected_events=len(selected), window_mentions=len(matched)+len(orphan),
                  matched_mentions=len(matched), orphan_mentions=len(orphan),
                  event_documents=len(pairs), distinct_documents=len(snapshot['documents']))
    if any(snapshot['counts'][name] != value for name,value in checks.items()):
        raise ValueError('Analytical row reconciliation failed')
    if schemas is not None:
        from jsonschema import Draft202012Validator, FormatChecker
        schema = json.loads((schemas/'b02_snapshot.schema.json').read_text(encoding='utf-8'))
        Draft202012Validator.check_schema(schema)
        Draft202012Validator(schema, format_checker=FormatChecker()).validate(snapshot)
        for feed, name in (('events','event_observations'), ('mentions','mention_observations')):
            schema = json.loads((schemas/(feed+'.schema.json')).read_text(encoding='utf-8'))
            validator = Draft202012Validator(schema, format_checker=FormatChecker())
            for row in snapshot[name]:
                for reference in row['source_references']:
                    validator.validate({**row['typed_record'], **reference})
    return dict(status='B02_READBACK_OK', snapshot_id=snapshot['snapshot_id'],
                json_schema_validated=schemas is not None, **checks)


def run(args):
    if args.verify is not None:
        return verify(args.verify, args.schemas)
    policy_path = ROOT/'configs/model/deduplication.v1.proposed.json'
    proposed = json.loads(policy_path.read_text(encoding='utf-8'))
    if proposed != POLICY or digest(proposed) != policy_path.with_suffix('.sha256').read_text().strip():
        raise ValueError('Unsupported B02 policy/configuration digest mismatch')
    if not all((args.events, args.mentions, args.start, args.end, args.cutoff, args.output)):
        raise ValueError('events, mentions, start, end, cutoff, and output are required')
    if not 1 <= args.max_rows <= 10000:
        raise ValueError('Reference run limit must be between 1 and 10,000')
    event_rows = read_rows(args.events, args.max_rows)
    mention_rows = read_rows(args.mentions, args.max_rows)
    if len(event_rows) + len(mention_rows) > args.max_rows:
        raise ValueError('Combined row limit exceeded')
    snapshot = build_snapshot(event_rows, mention_rows, start=args.start, end=args.end, cutoff=args.cutoff)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output/'snapshot.json').write_text(canonical(snapshot)+'\n', encoding='utf-8')
    (args.output/'policy.json').write_text(canonical(POLICY)+'\n', encoding='utf-8')
    for name in DATASETS:
        with (args.output/(name+'.jsonl')).open('w',encoding='utf-8',newline='\n') as stream:
            for row in snapshot[name]:
                stream.write(canonical(row)+'\n')
    manifest = dict(status='B02_REFERENCE_COMPLETE_NOT_SILVER_PUBLICATION',
        snapshot_id=snapshot['snapshot_id'], context=snapshot['context'], counts=snapshot['counts'],
        overlapping_diagnostics=snapshot['overlapping_diagnostics'],
        input_files={name:dict(path=str(path.resolve()),sha256=file_hash(path))
                     for name,path in (('events',args.events), ('mentions',args.mentions))},
        code_sha256={name:file_hash(ROOT/name) for name in (
            'src/grr/transform/as_of.py','src/grr/transform/parser.py','scripts/select_as_of.py')},
        output_files_sha256={path.name:file_hash(path) for path in sorted(args.output.iterdir())})
    (args.output/'run_manifest.json').write_text(json.dumps(manifest,indent=2)+'\n',encoding='utf-8')
    return dict(status=manifest['status'], snapshot_id=snapshot['snapshot_id'], counts=snapshot['counts'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('events','mentions','output','verify','schemas'):
        parser.add_argument('--'+name, type=Path)
    for name in ('start','end','cutoff'):
        parser.add_argument('--'+name)
    parser.add_argument('--max-rows', type=int, default=10000)
    try:
        print(json.dumps(run(parser.parse_args()),sort_keys=True))
    except (ValueError, OSError, KeyError) as exc:
        print('B02_FAILED '+type(exc).__name__+': '+str(exc),file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
