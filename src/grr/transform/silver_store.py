"""Private immutable Parquet releases with a final manifest/readback gate."""
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path,PurePosixPath
import shutil
import subprocess
import sys
import zipfile

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from .as_of import canonical,digest
from .silver_schema import ARROW_VERSION,coerce,logical,restore,spark_type

VERSION='grr.private_silver.v1.proposed'


def sha(path):
    with Path(path).open('rb') as stream:return hashlib.file_digest(stream,'sha256').hexdigest()


def safe_path(root,relative):
    path=PurePosixPath(relative)
    if path.is_absolute() or '\\' in relative or ':' in relative or '..' in path.parts:
        raise ValueError('Release paths must be relative and stay inside their release')
    target=(Path(root)/str(path)).resolve()
    if not target.is_relative_to(Path(root).resolve()):raise ValueError('Release path escapes root')
    return target


def exclusive_json(path,value):
    with path.open('x',encoding='utf-8',newline='\n') as stream:stream.write(canonical(value)+'\n')


def check_value(value,kind,nullable=True):
    if value is None:
        if not nullable:raise ValueError('Null in a required physical field')
        return
    if pa.types.is_struct(kind):
        if set(value)!=set(kind.names):raise ValueError('Physical struct field mismatch')
        for field in kind:check_value(value[field.name],field.type,field.nullable)
    elif pa.types.is_map(kind):
        for key,item in value.items() if isinstance(value,dict) else value:
            check_value(key,kind.key_type,False);check_value(item,kind.item_type)
    elif pa.types.is_list(kind):
        for item in value:check_value(item,kind.value_type,kind.value_field.nullable)


def keyed_digest(rows,primary_key):
    keyed={}
    for row in rows:
        key=tuple(row[name] for name in primary_key)
        if any(value is None for value in key) or key in keyed:raise ValueError('Null/duplicate persisted primary key')
        keyed[key]=digest(logical(row))
    result=hashlib.sha256(b''.join(bytes.fromhex(value) for _,value in sorted(keyed.items()))).hexdigest()
    return result,keyed


def write_table(root,name,rows,schema,primary_key,max_rows=100000):
    if not 1<=max_rows<=100000:raise ValueError('Unsupported maximum Parquet file row count')
    converted=[]
    for row in rows:
        if set(row)!=set(schema.names):raise ValueError('Silver row/schema column mismatch: '+name)
        value={field.name:coerce(row[field.name],field.type) for field in schema}
        for field in schema:check_value(value[field.name],field.type,field.nullable)
        converted.append(value)
    table=pa.Table.from_pylist(converted,schema=schema)
    table.validate(full=True)
    folder=Path(root)/'tables'/name
    folder.mkdir(parents=True,exist_ok=False)
    schema_folder=Path(root)/'schemas'
    schema_folder.mkdir(exist_ok=True)
    (schema_folder/(name+'.arrow')).write_bytes(schema.serialize().to_pybytes())
    exclusive_json(schema_folder/(name+'.spark.json'),spark_type(pa.struct(list(schema))))
    if len(rows):
        fmt=ds.ParquetFileFormat()
        options=fmt.make_write_options(compression='snappy',version='2.6',use_deprecated_int96_timestamps=False)
        ds.write_dataset(table,folder,format=fmt,file_options=options,
            partitioning=ds.partitioning(pa.schema([('available_day',pa.date32())]),flavor='hive'),
            basename_template='part-{i}.parquet',existing_data_behavior='error',
            max_rows_per_file=max_rows,max_rows_per_group=min(max_rows,100000),use_threads=False)
    else:pq.write_table(table,folder/'part-0.parquet',compression='snappy',version='2.6')
    restored=[{field.name:restore(value[field.name],field.type) for field in schema} for value in table.to_pylist()]
    content,keys=keyed_digest(restored,primary_key)
    files=sorted(folder.rglob('*.parquet'))
    available=[row['available_at'] for row in converted]
    return dict(dataset=name,schema_version='grr.silver.'+name+'.v1.proposed',format='parquet',delta_version=None,
        uri='tables/'+name,schema_uri='schemas/'+name+'.arrow',spark_schema_uri='schemas/'+name+'.spark.json',
        primary_key=primary_key,rows=len(rows),content_sha256=content,partition_by=['available_day'],
        minimum_available_at=logical(min(available)) if available else None,
        maximum_available_at=logical(max(available)) if available else None,
        partition_days=sorted({row['available_day'].isoformat() for row in converted}),
        parquet_files=[str(p.relative_to(root)).replace('\\','/') for p in files],
        parquet_bytes=sum(p.stat().st_size for p in files),file_count=len(files))


def read_table(root,entry):
    schema=pa.ipc.read_schema(pa.BufferReader(safe_path(root,entry['schema_uri']).read_bytes()))
    folder=safe_path(root,entry['uri'])
    actual=sorted(str(p.relative_to(root)).replace('\\','/') for p in folder.rglob('*.parquet'))
    if actual!=entry['parquet_files']:raise ValueError('Parquet file inventory mismatch')
    expected_physical=schema.remove(schema.get_field_index('available_day'))
    for relative in actual:
        path=safe_path(root,relative)
        physical=pq.read_schema(path)
        empty=pq.read_metadata(path).num_rows==0
        if not physical.equals(schema if empty else expected_physical,check_metadata=False):
            raise ValueError('Physical Parquet schema mismatch: '+relative)
    table=ds.dataset(folder,format='parquet',schema=schema,
        partitioning=ds.partitioning(pa.schema([('available_day',pa.date32())]),flavor='hive')).to_table()
    if table.num_rows>10000:raise ValueError('Bounded Silver reader row limit exceeded')
    result=[]
    for raw in table.to_pylist():
        row={field.name:restore(raw[field.name],field.type) for field in schema}
        for field in schema:check_value(row[field.name],field.type,field.nullable)
        if row['available_day']!=row['available_at'].date():raise ValueError('Partition date does not match UTC availability')
        result.append(row)
    content,keyed=keyed_digest(result,entry['primary_key'])
    if len(result)!=entry['rows'] or content!=entry['content_sha256']:raise ValueError('Persisted count/logical digest mismatch: '+entry['dataset'])
    observed=sorted({row['available_day'].isoformat() for row in result})
    if observed!=entry['partition_days']:raise ValueError('Partition bounds mismatch')
    available=[row['available_at'] for row in result]
    if (logical(min(available)) if available else None)!=entry['minimum_available_at'] or (logical(max(available)) if available else None)!=entry['maximum_available_at']:
        raise ValueError('Availability bounds mismatch')
    return result


def verify_release(root,candidate=False):
    root=Path(root).resolve()
    path=root/('candidate_release.json' if candidate else 'release.json')
    manifest=json.loads(path.read_text(encoding='utf-8'))
    if pa.__version__!=ARROW_VERSION:raise ValueError('Unpinned Arrow reader version')
    if manifest['schema_version']!=VERSION or manifest['publication_scope']!='private_draft':raise ValueError('Unsupported private release contract')
    if not candidate and (manifest['consumer_read_check']!='passed' or (root/'_SUCCESS').read_text().strip()!=sha(path)):
        raise ValueError('Release is not committed or its manifest digest changed')
    for relative,receipt in manifest['files'].items():
        file=safe_path(root,relative)
        if file.stat().st_size!=receipt['bytes'] or sha(file)!=receipt['sha256']:raise ValueError('Release artifact digest mismatch: '+relative)
    expected_files=set(manifest['files'])|{path.name}
    if not candidate:expected_files.add('_SUCCESS')
    actual_files={str(p.relative_to(root)).replace('\\','/') for p in root.rglob('*') if p.is_file()}
    if actual_files!=expected_files:raise ValueError('Unexpected/missing release file inventory')
    tables={entry['dataset']:read_table(root,entry) for entry in manifest['outputs']}
    if len(tables)!=len(manifest['outputs']):raise ValueError('Repeated table name')
    for name,rows in tables.items():
        for row in rows:
            if (row['silver_release_id']!=manifest['release_id'] or row['silver_run_id']!=manifest['run_id'] or
                row['silver_schema_version']!='grr.silver.'+name+'.v1.proposed' or
                row['data_mode']!=manifest['data_mode'] or row['config_sha256']!=manifest['config_sha256']):
                raise ValueError('Persisted table context mismatch')
    q=json.loads((root/'quality_report.json').read_text(encoding='utf-8'))
    if q['input_rows']!=q['accepted_rows']+q['rejected_rows']:raise ValueError('Parse reconciliation failed')
    for name in ('events','mentions','gkg_articles','quarantine'):
        count=q['source_version_counts'][name]
        if len(tables[name])!=count['unique_source_versions'] or count['raw_rows']!=count['unique_source_versions']+count['replay_rows']:
            raise ValueError('Persisted source version reconciliation failed')
    counts=q['analytical_counts']
    if len(tables['selected_events'])!=counts['selected_events'] or len(tables['orphan_mentions'])!=counts['orphan_mentions']:
        raise ValueError('Selected/orphan row mismatch')
    if len(tables['event_documents'])!=counts['event_documents'] or len(tables['documents'])!=counts['distinct_documents']:
        raise ValueError('Document denominator mismatch')
    selected={row['observation_id']:row for row in tables['selected_events']}
    matched=[row for row in tables['mentions'] if row['selected_as_of'] and row['join_status']=='matched']
    orphan=[row for row in tables['mentions'] if row['selected_as_of'] and row['join_status']=='orphan']
    if len(matched)!=counts['matched_mentions'] or len(orphan)!=counts['orphan_mentions']:raise ValueError('Mention join reconciliation failed')
    if {row['observation_id'] for row in orphan}!={row['observation_id'] for row in tables['orphan_mentions']}:
        raise ValueError('Orphan identity mismatch')
    for row in matched:
        event=selected.get(row['event_observation_id'])
        if event is None or event['event_id']!=row['event_id'] or event['available_day']!=row['available_day']:
            raise ValueError('Persisted event/mention join mismatch')
    if len(tables['geography'])!=len(selected) or len(tables['region_documents'])!=q['geography_counts']['region_document_rows']:
        raise ValueError('Geography association reconciliation failed')
    return dict(status='SILVER_READBACK_OK',release_id=manifest['release_id'],manifest_sha256=sha(path),
        mode='candidate' if candidate else 'committed',publication_scope=manifest['publication_scope'],
        data_complete=manifest['data_complete'],table_rows={name:len(rows) for name,rows in tables.items()},
        logical_hashes={entry['dataset']:entry['content_sha256'] for entry in manifest['outputs']},
        arrow_version=pa.__version__)


def build_release(*,b01,b02,b03,output,release_id,run_id,root,base_commit,max_rows=100000):
    from .silver_prepare import prepare,PRIMARY_KEYS
    from .silver_schema import schemas
    if not release_id or not run_id or any(ch not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._' for ch in release_id+run_id):
        raise ValueError('Safe explicit release/run identifiers are required')
    if len(base_commit)!=40 or any(ch not in '0123456789abcdef' for ch in base_commit):raise ValueError('Explicit base commit required')
    tables,quality,source=prepare(b01,b02,b03,release_id=release_id,run_id=run_id,root=root)
    physical=schemas(root)
    output=Path(output).resolve()
    output.mkdir(parents=True,exist_ok=False)
    for name,path in (('b01',b01),('b02',b02),('b03',b03)):
        shutil.copytree(path,output/'inputs'/name)
    provenance=output/'provenance'
    provenance.mkdir()
    code_files=[]
    for folder in ('src','scripts','configs','contracts','tests'):
        for path in (Path(root)/folder).rglob('*'):
            if path.is_file() and '__pycache__' not in path.parts and path.suffix in ('.py','.json','.sha256','.txt','.jsonl'):
                code_files.append(path)
    code_files+=list(Path(root).glob('requirements-*.txt'))
    code_files=sorted(set(code_files))
    code_hashes={str(path.relative_to(root)).replace('\\','/'):sha(path) for path in code_files}
    exclusive_json(provenance/'code_files.json',dict(base_commit=base_commit,code_state='uncommitted_worktree',
        explanation='base_commit identifies the tracked parent; the exact implementation is the archived content-hashed worktree',
        code_snapshot_sha256=digest(code_hashes),files=code_hashes))
    with zipfile.ZipFile(provenance/'code.zip','x',zipfile.ZIP_DEFLATED) as archive:
        for path in code_files:archive.write(path,str(path.relative_to(root)).replace('\\','/'))
    handoff=output/'handoff'
    handoff.mkdir()
    shutil.copy2(Path(root)/'scripts/read_silver_release.py',handoff/'read_silver_release.py')
    shutil.copy2(Path(root)/'scripts/read_silver_spark.py',handoff/'read_silver_spark.py')
    outputs=[write_table(output,name,tables[name],physical[name],PRIMARY_KEYS[name],max_rows) for name in sorted(tables)]
    shutil.copy2(Path(root)/'contracts/parsing-scoring/private_silver_manifest.schema.json',output/'schemas/release.schema.json')
    quality['physical_tables']={entry['dataset']:dict(rows=entry['rows'],parquet_bytes=entry['parquet_bytes'],
        file_count=entry['file_count'],partition_days=entry['partition_days']) for entry in outputs}
    quality['compaction']['status']=('not_needed_one_file_per_day' if all(entry['file_count']<=max(1,len(entry['partition_days'])) for entry in outputs)
                                     else 'explicit_file_bound_created_multiple_files; compact_only_into_new_run')
    exclusive_json(output/'quality_report.json',quality)
    files={str(path.relative_to(output)).replace('\\','/'):dict(bytes=path.stat().st_size,sha256=sha(path))
           for path in sorted(output.rglob('*')) if path.is_file()}
    manifest=dict(schema_version=VERSION,release_id=release_id,run_id=run_id,data_mode=quality['data_mode'],
        publication_scope='private_draft',status='staged',consumer_read_check='pending',
        methodology_status='draft',geography_review_status='pending',created_at=datetime.now(timezone.utc).isoformat().replace('+00:00','Z'),
        base_commit=base_commit,code_state='uncommitted_worktree',code_snapshot_sha256=digest(code_hashes),
        config_sha256=quality['parser_config_sha256'],dedup_config_sha256=quality['dedup_config_sha256'],
        geo_config_sha256=quality['geo_config_sha256'],input_release=source,as_of_context=quality['as_of_context'],
        coverage_start=quality['coverage_start'],coverage_end_exclusive=quality['coverage_end_exclusive'],
        data_complete=False,known_gaps=quality['known_gaps'],input_rows=quality['input_rows'],accepted_rows=quality['accepted_rows'],
        rejected_rows=quality['rejected_rows'],outputs=outputs,quality_report_uri='quality_report.json',
        arrow_version=ARROW_VERSION,vintage='as_published',supersedes_release_id=None,files=files)
    from jsonschema import Draft202012Validator,FormatChecker
    contract=json.loads((output/'schemas/release.schema.json').read_text(encoding='utf-8'))
    validator=Draft202012Validator(contract,format_checker=FormatChecker())
    validator.validate(manifest)
    exclusive_json(output/'candidate_release.json',manifest)
    # A fresh interpreter reads persisted Parquet via the bundled handoff and archived code.
    check=subprocess.run([sys.executable,str(handoff/'read_silver_release.py'),str(output),'--candidate'],
                         capture_output=True,text=True)
    if check.returncode!=0:raise ValueError('Separate consumer rejected candidate: '+check.stderr.strip())
    readback=json.loads(check.stdout)
    if readback['status']!='SILVER_READBACK_OK':raise ValueError('Consumer did not accept candidate')
    exclusive_json(output/'consumer_readback.json',readback)
    manifest['files'].update({name:dict(bytes=(output/name).stat().st_size,sha256=sha(output/name))
                             for name in ('candidate_release.json','consumer_readback.json')})
    manifest.update(status='private_draft_ready',consumer_read_check='passed')
    validator.validate(manifest)
    exclusive_json(output/'release.json',manifest)
    with (output/'_SUCCESS').open('x',encoding='ascii') as stream:stream.write(sha(output/'release.json')+'\n')
    return dict(status='PRIVATE_SILVER_READY',release_id=release_id,manifest_sha256=sha(output/'release.json'),
        table_rows={entry['dataset']:entry['rows'] for entry in outputs},output=str(output),data_complete=False)
