"""Lossless logical GKG view over retained typed inputs and a pinned pure parser."""
import json,hashlib
from pathlib import Path
from .as_of import canonical,digest

ENCODING='grr.gkg.derived_json.v1'
HASH_COLUMN='_grr_gkg_json_sha256'
_CACHE={}


def resource_fingerprint(project):
    root=Path(project);parts={}
    for folder in (root/'src/grr',root/'configs'):
        for path in folder.rglob('*'):
            if not path.is_file() or '__pycache__' in path.parts or path.suffix=='.pyc' or path.name=='derived_gkg_json.py':continue
            parts[path.relative_to(root).as_posix()]=hashlib.sha256(path.read_bytes()).hexdigest()
    if not parts:raise ValueError('Pinned decoder resources absent')
    return digest(parts)


def render(accepted,typed_json,observation_id,project,expected_fingerprint=None):
    if not accepted:return None
    if not typed_json or not observation_id:raise ValueError('Accepted GKG requires retained typed input and identity')
    from .gkg_regions import load_resources,parse_article
    key=(project,expected_fingerprint)
    if key not in _CACHE:
        if expected_fingerprint is not None and resource_fingerprint(project)!=expected_fingerprint:raise ValueError('Pinned decoder code/resources changed')
        _CACHE[key]=load_resources(project)
    resources=_CACHE[key]
    return canonical(parse_article(json.loads(typed_json),observation_id,resources[2],resources[3],resources[4]))


def encode(frame):
    from pyspark.sql import functions as F
    if 'gkg_parsed_json' not in frame.columns or HASH_COLUMN in frame.columns:raise ValueError('Expected a fresh logical GKG frame')
    return frame.withColumn(HASH_COLUMN,F.unhex(F.sha2('gkg_parsed_json',256))).drop('gkg_parsed_json')


def decode(frame,logical_columns,project,*,keep_hash=False,expected_fingerprint=None):
    from pyspark.sql import functions as F,types as T
    if HASH_COLUMN not in frame.columns or 'gkg_parsed_json' in frame.columns:raise ValueError('Unexpected encoded GKG layout')
    restore=F.udf(lambda accepted,typed,oid:render(accepted,typed,oid,project,expected_fingerprint),T.StringType())
    restored=frame.withColumn('gkg_parsed_json',restore('accepted','typed_json','observation_id'))
    return restored.select(*logical_columns,*([HASH_COLUMN] if keep_hash else []))


def mismatch(frame):
    from pyspark.sql import functions as F
    return ~F.unhex(F.sha2('gkg_parsed_json',256)).eqNullSafe(F.col(HASH_COLUMN))


def read_record(spark,record,project,worker_project='grrproject',*,verify_hashes=False):
    """Read a final manifest record as its complete 26-column logical Silver table."""
    physical=spark.read.parquet(record['uri'])
    if record.get('storage_encoding')!=ENCODING:return physical
    if record.get('kind')!='gkg':raise ValueError('Derived GKG encoding on another feed')
    fingerprint=record['encoding_resource_fingerprint']
    if resource_fingerprint(project)!=fingerprint:raise ValueError('Frozen logical reader resources differ')
    columns=[field['name'] for field in record['schema']['fields']]
    logical=decode(physical,columns,worker_project,keep_hash=True,expected_fingerprint=fingerprint)
    if verify_hashes and logical.where(mismatch(logical)).limit(1).count():raise ValueError('Stored derived GKG field hash differs')
    return logical.select(*columns)
