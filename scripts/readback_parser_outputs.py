"""Independent process readback of a B01 integration output directory.

Optionally validate draft JSON schemas on a machine with jsonschema already
installed. This is a parser integration check, not B04 publication acceptance.
"""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path


def digest(path):
    with path.open('rb') as handle:
        return hashlib.file_digest(handle, 'sha256').hexdigest()


def verify(directory, schemas=None):
    report = json.loads((directory / 'quality_report.json').read_text(encoding='utf-8'))
    expected_total = sum(row['input_rows'] for row in report['counts'].values())
    validators = {}
    if schemas is not None:
        from jsonschema import Draft202012Validator, FormatChecker
        for name in ('events', 'mentions', 'gkg_articles', 'quarantine'):
            schema = json.loads((schemas / (name + '.schema.json')).read_text(encoding='utf-8'))
            Draft202012Validator.check_schema(schema)
            validators[name] = Draft202012Validator(schema, format_checker=FormatChecker())
    actual = {feed: Counter(input_rows=0, accepted_rows=0, rejected_rows=0) for feed in ('events', 'mentions', 'gkg')}
    keys, output_hashes = set(), {}
    accepted_ids, rejected_ids = [], []
    for name in ('events', 'mentions', 'gkg_articles', 'quarantine'):
        path = directory / (name + '.jsonl')
        output_hashes[name] = digest(path)
        if output_hashes[name] != report['output_files_sha256'][name]:
            raise ValueError('Output file digest mismatch: ' + name)
        with path.open(encoding='utf-8') as stream:
            for line in stream:
                row = json.loads(line)
                if validators:
                    validators[name].validate(row)
                key = row['record_id']
                if key in keys:
                    raise ValueError('Repeated parser output source record key')
                keys.add(key)
                feed = row['feed']
                actual[feed]['input_rows'] += 1
                rejected = name == 'quarantine'
                actual[feed]['rejected_rows' if rejected else 'accepted_rows'] += 1
                (rejected_ids if rejected else accepted_ids).append(key)
                if row['input_release_id'] != report['input_release_id'] or row['config_sha256'] != report['config_sha256']:
                    raise ValueError('Output input-release/configuration mismatch')
                if not rejected and (row['input_delta_version'] != report['input_delta_version'] or row['input_format'] != 'bronze_delta'):
                    raise ValueError('Output is not pinned to the reported Bronze Delta input')
    if {k:dict(v) for k,v in actual.items()} != report['counts'] or len(keys) != expected_total:
        raise ValueError('Independent output row reconciliation failed')
    source_ids = set(json.loads((directory / 'source_record_ids.json').read_text()))
    if source_ids != keys:
        raise ValueError('Input and output record identities do not reconcile')
    return dict(status='READBACK_OK', rows=len(keys), counts=actual,
                input_release_id=report['input_release_id'], delta_version=report['input_delta_version'],
                application_id=report['application_id'], json_schema_validated=bool(validators),
                output_files_sha256=output_hashes)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--schemas', type=Path)
    args=parser.parse_args()
    result=verify(args.directory,args.schemas)
    print(json.dumps(result,sort_keys=True))


if __name__=='__main__':
    main()
