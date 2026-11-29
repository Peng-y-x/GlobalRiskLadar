import csv,io,sys,zipfile,hashlib
from pyspark.sql import SparkSession,functions as F
base,day,manifest_id=sys.argv[1:]
expected={r['filename']:(r['md5'],int(r['rows'])) for r in csv.DictReader(open('verified-'+day+'.tsv'),delimiter='\t')}
def unpack(pair):
    name=pair[0].rsplit('/',1)[-1]
    data=pair[1]
    actual=hashlib.md5(data).hexdigest()
    assert actual==expected[name][0]
    with zipfile.ZipFile(io.BytesIO(data)) as z, z.open(z.infolist()[0]) as f:
        for i,line in enumerate(f,1):
            yield day,name,actual,i,line
spark=SparkSession.builder.appName('risk-radar-backfill-'+day).getOrCreate()
try:
    jobs=spark.sparkContext.binaryFiles(base+'/backfill-input/'+day+'/*.zip',minPartitions=8)
    df=spark.createDataFrame(jobs.flatMap(unpack),'day string, source_file string, manifest_md5 string, line_no long, raw_line binary')
    target=base+'/backfill-bronze'
    (df.write.format('delta').mode('append').partitionBy('day').option('txnAppId','frozen-day-'+day+'-'+manifest_id).option('txnVersion',0).save(target))
    counts=(spark.read.format('delta').load(target).filter(F.col('day')==day).groupBy('source_file')
            .agg(F.count('*').alias('rows'),F.countDistinct('line_no').alias('unique_rows')).collect())
    assert {r.source_file:r.rows for r in counts}=={k:v[1] for k,v in expected.items()}
    assert all(r.rows==r.unique_rows for r in counts)
    print(f"BACKFILL_DAY_OK {day} files={len(counts)} rows={sum(r.rows for r in counts)} app={spark.sparkContext.applicationId}",flush=True)
finally:
    spark.stop()
