"""Independent Spark/HDFS handoff for a bounded private Parquet Silver release.

No producer checkout, H3, Arrow, or Delta connector is needed by this reader.
"""
import argparse
from datetime import date,datetime,timezone
import hashlib
import json
from pathlib import PurePosixPath
import sys


def canonical(value):
    if isinstance(value,datetime):value=value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')
    elif type(value) is date:value=value.isoformat()
    elif isinstance(value,dict):value={key:canonical_item(item) for key,item in value.items()}
    elif isinstance(value,list):value=[canonical_item(item) for item in value]
    return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)


def canonical_item(value):
    if hasattr(value,'asDict'):value=value.asDict(recursive=True)
    if isinstance(value,datetime):return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')
    if type(value) is date:return value.isoformat()
    if isinstance(value,dict):return {key:canonical_item(item) for key,item in value.items()}
    if isinstance(value,list):return [canonical_item(item) for item in value]
    return value


def structural(value):
    if isinstance(value,str):return value
    kind=value['type']
    if kind=='struct':return ('struct',tuple(sorted((field['name'],structural(field['type'])) for field in value['fields'])))
    if kind=='array':return ('array',structural(value['elementType']))
    if kind=='map':return ('map',structural(value['keyType']),structural(value['valueType']))
    return kind


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('release_uri')
    parser.add_argument('--report',help='New local report file for this independent read')
    args=parser.parse_args()
    from pyspark.sql import SparkSession
    spark=SparkSession.builder.appName('grr-b04-private-silver-readback').config('spark.sql.session.timeZone','UTC').getOrCreate()
    root=args.release_uri.rstrip('/')
    jvm=spark._jvm
    conf=spark.sparkContext._jsc.hadoopConfiguration()
    fs=jvm.org.apache.hadoop.fs.Path(root).getFileSystem(conf)
    def read(relative):
        path=PurePosixPath(relative)
        if path.is_absolute() or '..' in path.parts or '\\' in relative or ':' in relative:raise ValueError('Unsafe manifest path')
        stream=fs.open(jvm.org.apache.hadoop.fs.Path(root+'/'+relative))
        try:
            value=jvm.org.apache.commons.io.IOUtils.toByteArray(stream)
            try:return bytes(value)
            except ValueError:return bytes(int(item)&255 for item in value)
        finally:stream.close()
    try:
        raw=read('release.json')
        manifest=json.loads(raw)
        if read('_SUCCESS').decode().strip()!=hashlib.sha256(raw).hexdigest():raise ValueError('Uncommitted/changed manifest')
        if manifest['publication_scope']!='private_draft' or manifest['consumer_read_check']!='passed':raise ValueError('Release is not ready')
        for relative,receipt in manifest['files'].items():
            content=read(relative)
            if len(content)!=receipt['bytes'] or hashlib.sha256(content).hexdigest()!=receipt['sha256']:
                raise ValueError('HDFS artifact digest mismatch: '+relative)
        counts,logical_hashes={},{}
        for entry in manifest['outputs']:
            expected_schema=json.loads(read(entry['spark_schema_uri']))
            data=spark.read.option('basePath',root+'/'+entry['uri']).parquet(root+'/'+entry['uri'])
            if structural(data.schema.jsonValue())!=structural(expected_schema):raise ValueError('Spark physical type mismatch: '+entry['dataset'])
            rows=data.limit(10001).collect()
            if len(rows)>10000:raise ValueError('Bounded reader row limit exceeded')
            keyed={}
            for item in rows:
                row=item.asDict(recursive=True)
                if row['available_at'].date()!=row['available_day']:raise ValueError('Spark partition bound mismatch')
                key=tuple(row[name] for name in entry['primary_key'])
                if key in keyed or any(value is None for value in key):raise ValueError('Spark primary key violation')
                keyed[key]=hashlib.sha256(canonical(canonical_item(row)).encode('utf-8')).digest()
            content=hashlib.sha256(b''.join(value for _,value in sorted(keyed.items()))).hexdigest()
            if len(rows)!=entry['rows'] or content!=entry['content_sha256']:raise ValueError('Spark count/logical digest mismatch: '+entry['dataset'])
            counts[entry['dataset']]=len(rows)
            logical_hashes[entry['dataset']]=content
        report=dict(status='SPARK_SILVER_READBACK_OK',application_id=spark.sparkContext.applicationId,
            release_id=manifest['release_id'],manifest_sha256=hashlib.sha256(raw).hexdigest(),
            publication_scope='private_draft',data_complete=manifest['data_complete'],table_rows=counts,logical_hashes=logical_hashes)
        if args.report:
            with open(args.report,'x',encoding='utf-8') as stream:json.dump(report,stream,sort_keys=True);stream.write('\n')
        print(json.dumps(report,sort_keys=True));sys.stdout.flush()
    finally:spark.stop()


if __name__=='__main__':main()
