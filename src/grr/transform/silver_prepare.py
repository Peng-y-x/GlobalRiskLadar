"""Validate frozen B01/B02/B03 inputs and prepare private typed Silver records."""
from collections import Counter,defaultdict
from copy import deepcopy
from datetime import datetime,timedelta,timezone
import hashlib
import json
from pathlib import Path

from .as_of import VERSION as AS_OF_VERSION,canonical,digest,instant
from .geography import load_resources,normalize_event
from .parser import identity

SOURCE_NAMES=('events','mentions','gkg_articles','quarantine')
PRIMARY_KEYS={name:['record_id','input_release_id','parser_version'] for name in SOURCE_NAMES}
PRIMARY_KEYS.update(selected_events=['event_key'],orphan_mentions=['observation_id'],geography=['geo_record_id'],
    event_regions=['event_key','region_kind','region_id'],event_documents=['event_key','document_id'],
    documents=['document_id'],region_documents=['region_kind','region_id','document_id'])


def file_hash(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream,'sha256').hexdigest()


def read_jsonl(path,maximum=10000):
    if path.stat().st_size>256*1024*1024:raise ValueError('Bounded input byte limit exceeded')
    result=[]
    with path.open(encoding='utf-8') as stream:
        for line in stream:
            if len(result)>=maximum:raise ValueError('Bounded input row limit exceeded')
            result.append(json.loads(line))
    return result


def collapse_sources(rows):
    groups={}
    for row in rows:
        key=(row['record_id'],row['input_release_id'],row['parser_version'])
        if identity(row['file_id'],row['archive_member'],row['line_no'])!=row['record_id']:
            raise ValueError('Source identity mismatch')
        semantic={k:v for k,v in row.items() if k not in ('run_id','release_id','raw_pointer')}
        reference={k:row[k] for k in ('release_id','run_id','raw_pointer')}
        if key not in groups:
            groups[key]=dict(semantic=deepcopy(semantic),references={},replay_count=-1)
        group=groups[key]
        if canonical(group['semantic'])!=canonical(semantic):raise ValueError('Conflicting immutable source version')
        group['references'][canonical(reference)]=reference
        group['replay_count']+=1
    result=[]
    for key,group in sorted(groups.items()):
        references=[v for _,v in sorted(group['references'].items())]
        result.append(dict(row={**group['semantic'],**references[0]},references=references,replay_count=group['replay_count']))
    return result


def prepare(b01,b02,b03,*,release_id,run_id,root):
    """Input verification is completed before a release directory can be created."""
    from jsonschema import Draft202012Validator,FormatChecker
    # These imports deliberately resolve to the caller's reviewed project scripts.
    from select_as_of import verify as verify_b02
    from normalize_geography import verify as verify_b03
    contracts=Path(root)/'contracts/parsing-scoring'
    q=json.loads((b01/'quality_report.json').read_text(encoding='utf-8'))
    frozen=json.loads((b01/'input_release.json').read_text(encoding='utf-8'))
    mode=q['data_mode']
    if mode not in ('fixture','real','replay'):raise ValueError('Invalid input mode')
    if q['input_manifest_sha256']!=file_hash(b01/'input_release.json'):
        raise ValueError('Frozen input manifest digest mismatch')
    if frozen['release_id']!=q['input_release_id'] or frozen['delta_version']!=q['input_delta_version']:
        raise ValueError('Frozen release identity/version mismatch')
    if mode=='real' and (q['status']!='B01_DELTA_PARSER_OK_NOT_SILVER_PUBLICATION' or
                         frozen['schema_version']!='grr.bronze.v1' or type(frozen['delta_version']) is not int):
        raise ValueError('Real Silver requires the verified frozen Bronze Delta input')
    if mode=='fixture' and frozen['data_mode']!='fixture':raise ValueError('Fixture input must be labelled fixture')
    records={}
    if set(q['output_files_sha256'])!=set(SOURCE_NAMES):raise ValueError('Unexpected B01 file inventory')
    raw_counts={feed:Counter(input_rows=0,accepted_rows=0,rejected_rows=0) for feed in ('events','mentions','gkg')}
    all_rows=[]
    for name in SOURCE_NAMES:
        path=b01/(name+'.jsonl')
        if file_hash(path)!=q['output_files_sha256'][name]:raise ValueError('B01 output digest mismatch: '+name)
        schema=json.loads((contracts/(name+'.schema.json')).read_text(encoding='utf-8'))
        validator=Draft202012Validator(schema,format_checker=FormatChecker())
        records[name]=read_jsonl(path)
        for row in records[name]:
            validator.validate(row)
            if row['data_mode']!=mode or row['config_sha256']!=q['config_sha256'] or row['input_release_id']!=q['input_release_id']:
                raise ValueError('B01 input context mismatch')
            raw_counts[row['feed']]['input_rows']+=1
            raw_counts[row['feed']]['rejected_rows' if name=='quarantine' else 'accepted_rows']+=1
            all_rows.append(row)
    if len(all_rows)>10000:raise ValueError('Private reference release row bound exceeded')
    if {k:dict(v) for k,v in raw_counts.items()}!=q['counts']:raise ValueError('B01 accepted/rejected reconciliation failed')
    # Validate the declared IDs/payload hashes against the already frozen per-file receipts.
    unique={}
    for row in all_rows:
        key=row['record_id']
        signature=(row['file_id'],row['archive_member'],row['line_no'],row['payload_sha256'])
        if key in unique and unique[key][0]!=signature:raise ValueError('Accepted/rejected source conflict')
        unique[key]=(signature,row)
    for receipt in frozen['files']:
        subset=sorted((row for _,row in unique.values() if row['file_id']==receipt['file_id']),key=lambda row:row['line_no'])
        content=hashlib.sha256(b''.join(bytes.fromhex(row['record_id'])+bytes.fromhex(row['payload_sha256']) for row in subset)).hexdigest()
        if len(subset)!=receipt['rows'] or content!=receipt['content_digest']:
            raise ValueError('Frozen per-file identity/payload receipt mismatch')
    verify_b02(b02,contracts)
    verify_b03(b03,contracts,input_b02=b02)
    s2=json.loads((b02/'snapshot.json').read_text(encoding='utf-8'))
    s3=json.loads((b03/'snapshot.json').read_text(encoding='utf-8'))
    if s2['context']['config_sha256']!=q['config_sha256'] or s2['context']['data_mode']!=mode:
        raise ValueError('B01/B02 method or mode mismatch')
    m2=json.loads((b02/'run_manifest.json').read_text())
    for name in ('events','mentions'):
        if m2['input_files'][name]['sha256']!=q['output_files_sha256'][name]:
            raise ValueError('B02 is not derived from the supplied B01 output')
    policy,crosswalk=load_resources(root)
    if policy['input_methodology_sha256']!=q['config_sha256']:raise ValueError('B01/geography method mismatch')
    selected={row['observation_id'] for row in s2['events']}
    joined={row['observation_id']:row for row in s2['mentions']}
    geo_index={row['observation_id']:row for row in s3['geography']}
    start,end,cutoff=map(instant,(s2['context']['start'],s2['context']['end'],s2['context']['cutoff']))
    tables={name:[] for name in PRIMARY_KEYS}
    receipts={row['file_id']:row for row in frozen['files']}
    source_version_counts={}
    contexts=set()
    def meta(dataset,available):
        return dict(silver_schema_version='grr.silver.'+dataset+'.v1.proposed',silver_release_id=release_id,
            silver_run_id=run_id,data_mode=mode,config_sha256=q['config_sha256'],available_day=instant(available).date().isoformat())
    for name in SOURCE_NAMES:
        groups=collapse_sources(records[name])
        source_version_counts[name]=dict(raw_rows=len(records[name]),unique_source_versions=len(groups),
            replay_rows=sum(group['replay_count'] for group in groups))
        for group in groups:
            source=group['row']
            obs=identity(AS_OF_VERSION,source['feed'],[source['record_id'],source['input_release_id'],source['parser_version']])
            available=source.get('available_at',receipts[source['file_id']]['available_utc'])
            row={**meta(name,available),**{key:source[key] for key in
                ('record_id','file_id','input_release_id','parser_version','payload_sha256','raw_pointer')},
                'observation_id':obs,'input_delta_version':source.get('input_delta_version',q['input_delta_version']),
                'available_at':available,'availability_basis':'provider_slot_for_quarantine' if name=='quarantine' else 'B01_available_at',
                'source_references':group['references'],'source_replay_count':group['replay_count'],'source_record':source}
            if name=='events':
                geo=normalize_event(source,policy,crosswalk)
                if obs in geo_index and geo!=geo_index[obs]:raise ValueError('Selected geography changed from B03')
                row.update(event_id=source['event_id'],event_key='gdelt:event:'+source['event_id'],
                    event_occurrence_day=source['event_occurrence_day'],date_added=source['date_added'],
                    quad_class=source['quad_class'],goldstein=source['goldstein'],country_code=geo['country_code'],
                    h3_cell=geo['h3_cell'],geo_status=geo['geo_status'],selected_as_of=obs in selected,geography=geo)
                if row['selected_as_of']:
                    tables['selected_events'].append({**row,**meta('selected_events',available)})
            elif name=='mentions':
                match=joined.get(obs)
                row.update(**{key:source[key] for key in ('event_id','document_id','source_collection','source_document_id','mention_time','tone')},
                    event_key='gdelt:event:'+source['event_id'],selected_as_of=match is not None,
                    join_status=match['join_status'] if match else 'not_evaluated',
                    join_reason=match['join_reason'] if match else 'outside_selected_as_of_window',
                    event_observation_id=match['event_observation_id'] if match else None)
                if row['join_status']=='orphan':tables['orphan_mentions'].append({**row,**meta('orphan_mentions',available)})
            elif name=='gkg_articles':
                row.update(**{key:source[key] for key in ('document_id','source_collection','source_document_id','report_time','tone')},
                    selected_as_of=start<=instant(available)<end and instant(available)<=cutoff,
                    nested_semantics_status='B05_article_region_semantics_pending')
            else:row.update(**{key:source[key] for key in ('feed','field','rule','reason')})
            tables[name].append(row)
    available_by_obs={row['observation_id']:row['available_at'] for row in s3['geography']}
    for name,rows in (('geography',s3['geography']),('event_regions',s3['event_regions']),
                      ('event_documents',s2['event_documents']),('documents',s2['documents']),('region_documents',s3['region_documents'])):
        for source in rows:
            available=source.get('available_at',available_by_obs.get(source.get('observation_id')))
            if available is None:raise ValueError('Derived record lacks an eligible availability time')
            tables[name].append({**deepcopy(source),**meta(name,available),'available_at':available})
    for name,rows in tables.items():
        keys=[tuple(row[key] for key in PRIMARY_KEYS[name]) for row in rows]
        if len(set(keys))!=len(keys):raise ValueError('Duplicate Silver table primary key: '+name)
        rows.sort(key=lambda row:tuple(row[key] for key in PRIMARY_KEYS[name]))
    if len(tables['selected_events'])!=s2['counts']['selected_events'] or len(tables['orphan_mentions'])!=s2['counts']['orphan_mentions']:
        raise ValueError('Analytical selection/orphan inventory mismatch')
    slots=sorted({instant(row['available_utc']) for row in frozen['files']})
    coverage_start=slots[0]
    coverage_end=slots[-1]+timedelta(minutes=15)
    intervals=[dict(start=point.isoformat().replace('+00:00','Z'),end_exclusive=(point+timedelta(minutes=15)).isoformat().replace('+00:00','Z')) for point in slots]
    quality=dict(schema_version='grr.silver_quality.v1.proposed',data_mode=mode,
        input_release_id=q['input_release_id'],input_delta_version=q['input_delta_version'],
        input_parser_application_id=q.get('application_id'),input_rows=sum(c['input_rows'] for c in raw_counts.values()),
        accepted_rows=sum(c['accepted_rows'] for c in raw_counts.values()),rejected_rows=sum(c['rejected_rows'] for c in raw_counts.values()),
        parse_counts={k:dict(v) for k,v in raw_counts.items()},source_version_counts=source_version_counts,
        analytical_counts=s2['counts'],deduplication_diagnostics=s2['overlapping_diagnostics'],geography_counts=s3['counts'],
        parser_field_diagnostics=q.get('overlapping_field_diagnostics',{}),
        source_intervals=intervals,coverage_start=coverage_start.isoformat().replace('+00:00','Z'),
        coverage_end_exclusive=coverage_end.isoformat().replace('+00:00','Z'),as_of_context=s2['context'],
        data_complete=False,known_gaps=['Bounded provider-slot pilot; not a complete UTC day or historical evaluation window',
            'Unmatched event history remains unresolved for '+str(s2['counts']['orphan_mentions'])+' Mentions',
            'B05 GKG article-region semantics pending','P02/P04 freeze and Person 3 geography agreement/site check pending'],
        late_data=dict(status='not_measurable_from_provider_slot_proxy',late_rows=None,
            explanation='Source occurrence age is not ingestion lateness; provider slots do not establish actual first observation'),
        methodology_status='draft',geography_review_status='pending',publication_scope='private_draft',
        parser_config_sha256=q['config_sha256'],dedup_config_sha256=s2['context']['policy_sha256'],
        geo_config_sha256=s3['context']['geo_config_sha256'],country_crosswalk_sha256=s3['context']['country_crosswalk_sha256'],
        changed_keys_comparison='initial_snapshot_against_empty_baseline',
        changed_keys={name:dict(inserted=len(rows),updated=0,removed=0,unchanged=0) for name,rows in tables.items()},
        compaction=dict(status='pilot_written_coalesced_by_day',rewrote_existing_release=False,
            condition='Only compact into a new private run if measured file counts justify it; verify identical logical hashes'))
    source_info=dict(release_id=frozen['release_id'],delta_version=frozen['delta_version'],
        input_manifest_sha256=file_hash(b01/'input_release.json'),input_parser_report_sha256=file_hash(b01/'quality_report.json'),
        b02_snapshot_id=s2['snapshot_id'],b03_snapshot_id=s3['snapshot_id'])
    return tables,quality,source_info
