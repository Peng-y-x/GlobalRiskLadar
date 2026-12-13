"""Pure B01/B03 projection of immutable Bronze CDF inserts for streaming Silver."""
from .parser import SourceRecord,parse_record,identity
from .as_of import VERSION as AS_OF_VERSION,canonical,instant
from .geography import normalize_event

def project_bronze(record,*,source_uri,resources,release_id,run_id,data_mode):
    policy,baseline,daily=resources
    if record.get('_change_type')!='insert':raise ValueError('Bronze update/delete requires a B11 repair vintage')
    if record.get('schema_version')!='grr.bronze.v1':raise ValueError('Unsupported Bronze envelope')
    version=record['_commit_version']
    if type(version) is not int or version<0:raise ValueError('Exact Bronze CDF version required')
    source=SourceRecord(**{k:record[k] for k in ('feed','file_id','record_id','archive_member','line_no','available_utc','canonical_url','manifest_md5','payload_sha256')},
        raw_payload=bytes(record['raw_payload']),raw_pointer=source_uri+'@'+str(version)+'#'+record['record_id'],
        input_release_id=record['release_id'],input_delta_version=version,input_format='bronze_delta')
    parsed=parse_record(source,release_id=release_id,run_id=run_id,data_mode=data_mode,config_sha256=daily[0]['input_methodology_sha256'])
    row=parsed.row;oid=identity(AS_OF_VERSION,record['feed'],[record['record_id'],record['release_id'],row['parser_version']])
    assignments=[]
    if parsed.accepted and record['feed']=='events':
        geo=normalize_event(row,daily[1],daily[2])
        if geo['country_eligible']:assignments.append(dict(region_kind='country',region_id=geo['country_code']))
        if geo['h3_cell']:assignments.append(dict(region_kind='cell',region_id=geo['h3_cell']))
    return dict(accepted=parsed.accepted,observation_id=oid,record_id=record['record_id'],payload_sha256=record['payload_sha256'],
        input_release_id=record['release_id'],input_delta_version=version,feed=record['feed'],
        available_at=instant(row['available_at']) if parsed.accepted else None,
        event_key='gdelt:event:'+row['event_id'] if parsed.accepted and row.get('event_id') else None,
        event_id=row.get('event_id'),event_occurrence_day=row.get('event_occurrence_day'),quad_class=row.get('quad_class'),
        goldstein=row.get('goldstein'),document_id=row.get('document_id'),tone=row.get('tone'),
        typed_json=canonical(row) if parsed.accepted else None,assignments=assignments,
        quarantine_json=None if parsed.accepted else canonical(row),raw_payload=bytes(record['raw_payload']))
