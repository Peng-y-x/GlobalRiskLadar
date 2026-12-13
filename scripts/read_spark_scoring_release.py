"""Fresh-process Spark consumer gate for a private B09 candidate release."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import sys


def structural(spec):
    if isinstance(spec,str):return spec
    if spec['type']=='struct':return ('struct',tuple(sorted((f['name'],structural(f['type'])) for f in spec['fields'])))
    if spec['type']=='array':return ('array',structural(spec['elementType']))
    if spec['type']=='map':return ('map',structural(spec['keyType']),structural(spec['valueType']))
    return spec['type']


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('release_uri');parser.add_argument('--report',type=Path,required=True);parser.add_argument('--commit',action='store_true')
    args=parser.parse_args()
    from pyspark.sql import SparkSession,functions as F
    spark=SparkSession.builder.appName('grr-b09-independent-consumer').config('spark.sql.session.timeZone','UTC').getOrCreate()
    spark.sparkContext.setLogLevel('WARN');jvm=spark._jvm;conf=spark.sparkContext._jsc.hadoopConfiguration();root=args.release_uri.rstrip('/')
    fs=jvm.org.apache.hadoop.fs.Path(root).getFileSystem(conf)

    def read(uri):
        stream=fs.open(jvm.org.apache.hadoop.fs.Path(uri))
        try:
            data=jvm.org.apache.commons.io.IOUtils.toByteArray(stream)
            try:return bytes(data)
            except ValueError:return bytes(int(v)&255 for v in data)
        finally:stream.close()

    def write(name,value):
        raw=(json.dumps(value,sort_keys=True,allow_nan=False)+'\n').encode();stream=fs.create(jvm.org.apache.hadoop.fs.Path(root+'/'+name),False)
        try:stream.write(bytearray(raw))
        finally:stream.close()
        return raw

    try:
        candidate_raw=read(root+'/candidate_release.json');manifest=json.loads(candidate_raw)
        if manifest['status']!='B09_SPARK_PARITY_OK' or manifest['alerts_enabled'] or manifest['publication_scope']!='private_reference':raise ValueError('Candidate did not pass producer gates')
        for uri,expected in manifest['files'].items():
            raw=read(uri)
            if len(raw)!=expected['bytes'] or hashlib.sha256(raw).hexdigest()!=expected['sha256']:raise ValueError('Persisted file digest mismatch: '+uri)
        tables=[]
        for output in manifest['outputs']:
            data=spark.read.parquet(output['uri'])
            if structural(data.schema.jsonValue())!=structural(output['schema']):raise ValueError('Consumer schema mismatch: '+output['uri'])
            keys=['region_kind','region_id','feature_day']+(['component'] if output['dataset']=='baselines' else ['variant'] if output['dataset']=='risk_scores' else [])
            n=data.count()
            if n!=output['rows'] or data.select(*keys).distinct().count()!=n:raise ValueError('Consumer count/key mismatch')
            for key in keys:
                if data.where(F.col(key).isNull()).limit(1).count():raise ValueError('Null persisted primary key')
            if data.where((F.col('release_id')!=manifest['release_id'])|(F.col('run_id')!=manifest['run_id'])|F.col('alerts_enabled')).limit(1).count():raise ValueError('Consumer release metadata mismatch')
            if output['dataset']=='risk_scores':
                if data.where((F.col('score').isNotNull()&(F.size('missing_components')>0))|((F.col('threshold_valid_days')<300)&F.col('threshold').isNotNull())).limit(1).count():raise ValueError('Invalid persisted score/threshold eligibility')
                if output['data_mode']=='real' and data.where(F.col('score').isNotNull()|F.col('threshold').isNotNull()|F.col('reference_crossing').isNotNull()).limit(1).count():raise ValueError('Real pilot invented historical eligibility')
            tables.append(dict(case=output['case'],dataset=output['dataset'],rows=n,keys=keys,schema_checked=True))
        receipt=dict(status='B09_INDEPENDENT_SPARK_READBACK_OK',application_id=spark.sparkContext.applicationId,spark_version=spark.version,
            candidate_sha256=hashlib.sha256(candidate_raw).hexdigest(),release_id=manifest['release_id'],tables=tables,files_checked=len(manifest['files']),alerts_enabled=False)
        if args.commit:
            receipt_raw=write('consumer_readback.json',receipt)
            manifest.update(status='B09_PRIVATE_DRAFT_READY',consumer_read_check='passed',consumer_readback=receipt,
                published_at_utc=datetime.now(timezone.utc).isoformat().replace('+00:00','Z'))
            manifest['files'].update({root+'/candidate_release.json':dict(bytes=len(candidate_raw),sha256=hashlib.sha256(candidate_raw).hexdigest()),
                root+'/consumer_readback.json':dict(bytes=len(receipt_raw),sha256=hashlib.sha256(receipt_raw).hexdigest())})
            release_raw=write('release.json',manifest)
            stream=fs.create(jvm.org.apache.hadoop.fs.Path(root+'/_SUCCESS'),False)
            try:stream.write(bytearray((hashlib.sha256(release_raw).hexdigest()+'\n').encode()))
            finally:stream.close()
            receipt.update(publication_scope='private_reference',manifest_sha256=hashlib.sha256(release_raw).hexdigest(),status='B09_PRIVATE_RELEASE_READY')
        args.report.write_text(json.dumps(receipt,indent=2,sort_keys=True)+'\n');print(json.dumps(receipt,sort_keys=True));sys.stdout.flush()
    finally:spark.stop()


if __name__=='__main__':main()
