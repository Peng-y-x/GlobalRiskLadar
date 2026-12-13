"""Explicit physical Arrow schemas for private Silver v1 draft tables."""
from datetime import date,datetime,timezone
import json
from pathlib import Path

import pyarrow as pa

ROOT=Path(__file__).resolve().parents[3]
ARROW_VERSION='26.0.1'
UTC=pa.timestamp('us',tz='UTC')


def arrow_type(spec):
    choices=spec.get('anyOf',[])
    if choices:
        spec=next(item for item in choices if item.get('type')!='null')
    kind=spec.get('type')
    if kind is None:
        sample=spec.get('const',next((v for v in spec.get('enum',[]) if v is not None),''))
        kind='boolean' if type(sample) is bool else 'integer' if type(sample) is int else 'string'
    if kind=='string':
        return UTC if spec.get('format')=='date-time' else pa.date32() if spec.get('format')=='date' else pa.string()
    if kind=='integer':return pa.int64()
    if kind=='number':return pa.float64()
    if kind=='boolean':return pa.bool_()
    if kind=='array':return pa.list_(arrow_type(spec['items']))
    if kind=='object':
        if 'properties' in spec:
            required=set(spec.get('required',[]))
            return pa.struct([pa.field(name,arrow_type(value),nullable=name not in required or nullable(value))
                              for name,value in spec['properties'].items()])
        return pa.map_(pa.string(),arrow_type(spec['additionalProperties']))
    raise ValueError('Unsupported source contract type: '+str(kind))


def nullable(spec):
    return spec.get('type')=='null' or any(item.get('type')=='null' for item in spec.get('anyOf',[])) or None in spec.get('enum',[])


def source_schema(name,root=ROOT):
    contract=json.loads((Path(root)/'contracts/parsing-scoring'/(name+'.schema.json')).read_text(encoding='utf-8'))
    return arrow_type(contract)


def silver_meta():
    return [pa.field('silver_schema_version',pa.string(),False),pa.field('silver_release_id',pa.string(),False),
            pa.field('silver_run_id',pa.string(),False),pa.field('data_mode',pa.string(),False),
            pa.field('config_sha256',pa.string(),False),pa.field('available_day',pa.date32(),False)]


def schemas(root=ROOT):
    if pa.__version__!=ARROW_VERSION:
        raise ValueError('Install the pinned requirements-silver.txt Arrow runtime')
    refs=pa.list_(pa.struct([pa.field(name,pa.string(),False) for name in ('release_id','run_id','raw_pointer')]))
    common=silver_meta()+[pa.field(name,pa.string(),False) for name in
        ('record_id','file_id','input_release_id','parser_version','observation_id','payload_sha256','raw_pointer')]
    common += [pa.field('input_delta_version',pa.int64()),pa.field('available_at',UTC,False),
               pa.field('availability_basis',pa.string(),False),pa.field('source_references',refs,False),
               pa.field('source_replay_count',pa.int64(),False)]
    event=common+[
        pa.field('event_id',pa.string(),False),pa.field('event_key',pa.string(),False),
        pa.field('event_occurrence_day',pa.date32(),False),pa.field('date_added',UTC,False),
        pa.field('quad_class',pa.int64()),pa.field('goldstein',pa.float64()),
        pa.field('country_code',pa.string()),pa.field('h3_cell',pa.string()),pa.field('geo_status',pa.string(),False),
        pa.field('selected_as_of',pa.bool_(),False),pa.field('geography',source_schema('event_geography',root),False),
        pa.field('source_record',source_schema('events',root),False)]
    mention=common+[
        pa.field(name,pa.string(),False) for name in ('event_id','event_key','document_id','source_collection','source_document_id')]
    mention += [pa.field('mention_time',UTC,False),pa.field('tone',pa.float64()),pa.field('selected_as_of',pa.bool_(),False),
        pa.field('join_status',pa.string(),False),pa.field('join_reason',pa.string()),pa.field('event_observation_id',pa.string()),
        pa.field('source_record',source_schema('mentions',root),False)]
    gkg=common+[pa.field(name,pa.string(),False) for name in ('document_id','source_collection','source_document_id')]
    gkg += [pa.field('report_time',UTC),pa.field('tone',pa.float64()),pa.field('selected_as_of',pa.bool_(),False),
            pa.field('nested_semantics_status',pa.string(),False),pa.field('source_record',source_schema('gkg_articles',root),False)]
    quarantine=common+[pa.field('feed',pa.string(),False),pa.field('field',pa.string()),
        pa.field('rule',pa.string(),False),pa.field('reason',pa.string(),False),
        pa.field('source_record',source_schema('quarantine',root),False)]
    result={name:pa.schema(fields) for name,fields in (
        ('events',event),('selected_events',event),('mentions',mention),('orphan_mentions',mention),
        ('gkg_articles',gkg),('quarantine',quarantine))}
    b02=json.loads((Path(root)/'contracts/parsing-scoring/b02_snapshot.schema.json').read_text())['$defs']
    for name,contract in (('geography',json.loads((Path(root)/'contracts/parsing-scoring/event_geography.schema.json').read_text())),
                         ('event_regions',json.loads((Path(root)/'contracts/parsing-scoring/event_regions.schema.json').read_text())),
                         ('event_documents',b02['event_document']),('documents',b02['document']),('region_documents',b02['region_document'])):
        fields=list(arrow_type(contract))
        if 'available_at' not in {field.name for field in fields}:
            fields.append(pa.field('available_at',UTC,False))
        existing={field.name for field in fields}
        result[name]=pa.schema(silver_meta()+[field for field in fields if field.name not in {f.name for f in silver_meta()}])
    return result


def coerce(value,kind):
    if value is None:return None
    if pa.types.is_timestamp(kind):
        point=value if isinstance(value,datetime) else datetime.fromisoformat(value.replace('Z','+00:00'))
        if point.tzinfo is None or point.utcoffset().total_seconds()!=0:
            raise ValueError('Silver timestamp must explicitly be UTC')
        return point.astimezone(timezone.utc)
    if pa.types.is_date(kind):return value if type(value) is date else date.fromisoformat(value)
    if pa.types.is_struct(kind):return {field.name:coerce(value[field.name],field.type) for field in kind}
    if pa.types.is_map(kind):
        items=value.items() if isinstance(value,dict) else value
        return [(key,coerce(item,kind.item_type)) for key,item in sorted(items)]
    if pa.types.is_list(kind):return [coerce(item,kind.value_type) for item in value]
    return value


def logical(value):
    """Stable JSON form shared by Arrow and Spark readers (UTC microseconds)."""
    if isinstance(value,datetime):
        return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')
    if type(value) is date:return value.isoformat()
    if isinstance(value,dict):return {key:logical(item) for key,item in value.items()}
    if isinstance(value,list):return [logical(item) for item in value]
    return value


def restore(value,kind):
    if value is None:return None
    if pa.types.is_struct(kind):return {field.name:restore(value[field.name],field.type) for field in kind}
    if pa.types.is_map(kind):
        items=value.items() if isinstance(value,dict) else value
        return {key:restore(item,kind.item_type) for key,item in sorted(items)}
    if pa.types.is_list(kind):return [restore(item,kind.value_type) for item in value]
    return value


def spark_type(kind):
    if pa.types.is_string(kind):return 'string'
    if pa.types.is_int64(kind):return 'long'
    if pa.types.is_float64(kind):return 'double'
    if pa.types.is_boolean(kind):return 'boolean'
    if pa.types.is_timestamp(kind):return 'timestamp'
    if pa.types.is_date(kind):return 'date'
    if pa.types.is_list(kind):return dict(type='array',elementType=spark_type(kind.value_type),containsNull=True)
    if pa.types.is_map(kind):return dict(type='map',keyType=spark_type(kind.key_type),valueType=spark_type(kind.item_type),valueContainsNull=True)
    if pa.types.is_struct(kind):return dict(type='struct',fields=[dict(name=f.name,type=spark_type(f.type),nullable=f.nullable,metadata={}) for f in kind])
    raise ValueError('Unsupported Spark contract type')
