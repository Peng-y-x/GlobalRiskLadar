"""Independent local file/Parquet readback and small C05/D05 review exports."""
from datetime import date,datetime,timezone
import hashlib
import json
from pathlib import Path,PurePosixPath
import sys
from urllib.parse import urlparse

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from grr.transform.spark_parity import normalized


def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def verify(release,export=None):
    import pyarrow as pa
    import pyarrow.dataset as ds
    from jsonschema import Draft202012Validator,FormatChecker
    release=Path(release).resolve();manifest=json.loads((release/'release.json').read_text())
    manifest_sha=sha(release/'release.json')
    if (release/'_SUCCESS').read_text().strip()!=manifest_sha or manifest['status']!='B09_PRIVATE_DRAFT_READY' or manifest['consumer_read_check']!='passed':
        raise ValueError('No committed private B09 release')
    schema=json.loads((ROOT/'contracts/parsing-scoring/b09_spark_release.schema.json').read_text())
    Draft202012Validator.check_schema(schema);Draft202012Validator(schema,format_checker=FormatChecker()).validate(manifest)
    source=PurePosixPath(urlparse(manifest['output_uri']).path)

    def local(uri):
        path=PurePosixPath(urlparse(uri).path);relative=path.relative_to(source)
        if '\\' in str(relative) or ':' in str(relative) or '..' in relative.parts:raise ValueError('Unsafe release path')
        result=(release/str(relative)).resolve()
        if not result.is_relative_to(release):raise ValueError('Release path escaped local root')
        return result

    for uri,expected in manifest['files'].items():
        path=local(uri)
        if path.stat().st_size!=expected['bytes'] or sha(path)!=expected['sha256']:raise ValueError('Transferred artifact digest mismatch: '+uri)
    archive=release/'provenance/code-and-input.zip'
    if sha(archive)!=manifest['source_archive_sha256']:raise ValueError('Executable producer archive changed')
    tables=[];collected={}
    for output in manifest['outputs']:
        folder=local(output['uri']);data=ds.dataset(folder,format='parquet',partitioning=ds.partitioning(pa.schema([('feature_day',pa.date32())]),flavor='hive'))
        table=data.to_table();rows=[normalized(row) for row in table.to_pylist()]
        keys=['region_kind','region_id','feature_day']+(['component'] if output['dataset']=='baselines' else ['variant'] if output['dataset']=='risk_scores' else [])
        if len(rows)!=output['rows'] or len({tuple(r[k] for k in keys) for r in rows})!=len(rows):raise ValueError('Transferred Parquet count/key mismatch')
        if any(any(r[k] is None for k in keys) or r['release_id']!=manifest['release_id'] or r['run_id']!=manifest['run_id'] or r['alerts_enabled'] for r in rows):
            raise ValueError('Transferred row release/eligibility mismatch')
        for field in table.schema:
            if field.name.endswith('_count') or field.name in ('event_count','valid_days','observed_history_days','threshold_valid_days'):
                if not pa.types.is_integer(field.type):raise ValueError('A persisted support/count is not integer: '+field.name)
        if not pa.types.is_date32(table.schema.field('feature_day').type):raise ValueError('Feature-day partition is not typed date32')
        collected[(output['case'],output['dataset'])]=rows
        tables.append(dict(case=output['case'],dataset=output['dataset'],rows=len(rows),primary_key=keys,physical_types={f.name:str(f.type) for f in table.schema}))
    if export:
        export=Path(export);export.mkdir(parents=True,exist_ok=False)
        for case,name in [('real','risk_scores'),('fixture','risk_scores'),('golden','risk_scores'),('real','variant_comparison'),('real','gkg_coverage')]:
            values=collected[(case,name)]
            (export/(case+'_'+name+'.jsonl')).write_text(''.join(json.dumps(r,sort_keys=True,allow_nan=False)+'\n' for r in values),encoding='utf-8')
        (export/'handoff_manifest.json').write_text(json.dumps(dict(status='B09_PRIVATE_REVIEW_SLICES',release_id=manifest['release_id'],run_id=manifest['run_id'],
            source_manifest_sha256=manifest_sha,published_at_utc=manifest['published_at_utc'],alerts_enabled=False,
            clock='known is the inherited conservative reference cutoff; actual private availability is published_at_utc in the manifest',
            drivers='zip(required_components, contributions); baseline rows join via observation_id and component within case/release',
            data_mode='each file and each row preserves real/fixture identity; synthetic histories are correctness-only',
            C05='Region-level samples only; exposure, assets and asset thresholds remain Person 3 responsibilities',
            D05='Frozen bounded query slices; this validation runtime is not a throughput benchmark',
            files={p.name:dict(bytes=p.stat().st_size,sha256=sha(p)) for p in export.iterdir() if p.is_file()}),indent=2)+'\n')
    real=collected[('real','risk_scores')];golden=collected[('golden','risk_scores')]
    if any(r['score'] is not None or r['threshold'] is not None or r['reference_crossing'] is not None for r in real):raise ValueError('Real history was manufactured')
    return dict(status='B09_LOCAL_PARQUET_READBACK_OK',manifest_sha256=manifest_sha,arrow_version=pa.__version__,files_checked=len(manifest['files']),
        tables=tables,total_table_rows=sum(t['rows'] for t in tables),real_score_rows=len(real),real_numeric_scores=0,
        golden_score_rows=len(golden),golden_numeric_scores=sum(r['score'] is not None for r in golden),
        golden_reference_crossings=sum(r['reference_crossing'] is True for r in golden),alerts_enabled=False)


if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('release',type=Path);parser.add_argument('--export',type=Path)
    args=parser.parse_args();print(json.dumps(verify(args.release,args.export),sort_keys=True))
