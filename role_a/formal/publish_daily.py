import sys,json,os,time
from pathlib import Path
from pyspark.sql import SparkSession,functions as F
spark=SparkSession.builder.appName('grr-formal-2024-bronze').getOrCreate()
sc=spark.sparkContext;sc.setLogLevel('WARN')
jpath=sc._jvm.org.apache.hadoop.fs.Path
fs=jpath('/').getFileSystem(sc._jsc.hadoopConfiguration())
def publish(src):
 m=json.loads(src.read_text());target=m['bronze_path'];dest=target.rsplit('/',1)[0]
 out=Path('published',src.parent.name,src.name);out.parent.mkdir(exist_ok=True,parents=True)
 if out.exists():return
 if not fs.exists(jpath(target+'/_delta_log/00000000000000000000.json')):
  spark.sql('CONVERT TO DELTA parquet.'+chr(96)+target+chr(96))
 actual=spark.read.format('delta').option('versionAsOf',0).load(target)
 assert len(actual.inputFiles())==m['parts']
 assert all('"' not in f['archive_member'] and '\\' not in f['archive_member'] for f in m['files'])
 rid=F.sha2(F.concat(F.lit('["'),F.col('file_id'),F.lit('","'),F.col('archive_member'),F.lit('",'),F.col('line_no').cast('string'),F.lit(']')),256)
 valid=(F.sha2('raw_payload',256)==F.col('payload_sha256'))&(rid==F.col('record_id'))&(F.col('release_id')==m['release_id'])
 rows=actual.groupBy('file_id').agg(F.count('*').alias('n'),F.countDistinct('line_no').alias('unique'),F.min('line_no').alias('lo'),F.max('line_no').alias('hi'),F.sum(F.when(valid,0).otherwise(1)).alias('bad')).collect()
 assert all(r.bad==0 and r.lo==1 and r.hi==r.n==r.unique for r in rows)
 assert {r.file_id:r.n for r in rows}=={s['file_id']:s['rows'] for s in m['files'] if s['rows']}
 assert sum(r.n for r in rows)==m['rows_expected']
 m.update(delta_version=0,rows_accepted=m['rows_expected'],rows_rejected=0,raw_payload_count=m['rows_expected'],application_id=sc.applicationId,schema=actual.schema.jsonValue())
 tmp=out.with_suffix('.tmp');tmp.write_text(json.dumps(m))
 remote=jpath(dest+'/release.json')
 if fs.exists(remote):
  existing=json.loads(spark.read.text(dest+'/release.json').first().value)
  assert {k:v for k,v in m.items() if k!='application_id'}=={k:v for k,v in existing.items() if k!='application_id'}
  tmp.write_text(json.dumps(existing))
 else:
  up=jpath(dest+'/release.json.tmp-'+str(time.time_ns()))
  fs.copyFromLocalFile(False,False,jpath(tmp.resolve().as_uri()),up)
  assert fs.rename(up,remote)
 tmp.replace(out)
 print('BRONZE_OK',m['release_id'],m['rows_accepted'],'missing',m['missing_slots'],sc.applicationId,flush=True)
 spark.catalog.clearCache()
try:
 for a in sys.argv[1:]:publish(Path(a))
finally:spark.stop()
