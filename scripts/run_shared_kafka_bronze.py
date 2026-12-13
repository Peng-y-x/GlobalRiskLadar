"""Read the shared mTLS topics into a private CDF-enabled Bronze checkpoint."""
import argparse,getpass,json,re,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT/'src'),str(ROOT/'role_a'),str(ROOT/'scripts')]
from shared_kafka_config import load_options
from shared_runtime import owner_namespace

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',required=True);p.add_argument('--code-sha256',required=True)
    p.add_argument('--identity-dir',type=Path,default=Path.home()/'.grr-team-v1');a=p.parse_args()
    prefix=owner_namespace(getpass.getuser())+'/global-risk-radar/streaming/'
    if not re.fullmatch(re.escape(prefix)+r'grr-shared-kafka\.[a-zA-Z0-9_]+',a.root):raise ValueError('Dedicated current-account shared stream root required')
    if not re.fullmatch('[0-9a-f]{64}',a.code_sha256):raise ValueError('Pinned code archive required')
    opts=load_options(a.identity_dir,'shared-'+a.root.rsplit('.',1)[1].lower().replace('_','-'))
    from pyspark.sql import SparkSession,functions as F
    from stream import decode,SCHEMA,STRINGS
    from run_stream_bridge import Files,latest_version
    from grr.transform.as_of import digest
    spark=SparkSession.builder.appName('grr-shared-p2-kafka-bronze').config('spark.sql.session.timeZone','UTC').getOrCreate();spark.sparkContext.setLogLevel('WARN')
    try:
        files=Files(spark);root=a.root;target=root+'/bronze_records';delivery=root+'/deliveries'
        files.fs(root).mkdirs(files.path(root));files.fs(root).setPermission(files.path(root),spark._jvm.org.apache.hadoop.fs.permission.FsPermission('700'))
        contract=dict(version='grr.shared_kafka_bronze.v1',source='shared_kafka_mirror',kafka_options=opts,code_sha256=a.code_sha256,
                      checkpoint=root+'/checkpoint',root=root,upstream_commit='d668254ef693912dc9287540666146638e95418a',alerts_enabled=False)
        files.write(root+'/contract.json',contract)
        spark.sql(f'CREATE TABLE IF NOT EXISTS delta.`{target}` ('+', '.join(k+' STRING' for k in STRINGS)+', line_no BIGINT, raw_payload BINARY) USING DELTA TBLPROPERTIES (\'delta.enableChangeDataFeed\'=\'true\')')
        source=spark.readStream.format('kafka').options(**opts).load()
        def persist(batch,epoch):
            receipt=root+'/commits/'+str(epoch).zfill(20)+'.json'
            if files.exists(receipt):return
            decoded=batch.select('topic','partition','offset','timestamp','value',F.udf(decode,SCHEMA)('value').alias('r')).select('topic','partition','offset','timestamp','value','r.*').cache()
            try:
                counts=[r.asDict() for r in decoded.groupBy('topic','feed','reason').count().collect()]
                decoded.write.format('delta').mode('append').option('txnAppId',root+'/deliveries/v1').option('txnVersion',epoch).save(delivery)
                valid=decoded.where('reason IS NULL').drop('topic','partition','offset','timestamp','value','reason')
                if valid.groupBy('record_id').agg(F.countDistinct('payload_sha256').alias('n')).where('n>1').limit(1).count():raise ValueError('Within-batch immutable identity conflict')
                valid.dropDuplicates(['record_id']).createOrReplaceTempView('shared_incoming')
                if batch.sparkSession.sql(f'SELECT 1 FROM shared_incoming i JOIN delta.`{target}` t ON i.record_id=t.record_id WHERE i.payload_sha256<>t.payload_sha256 LIMIT 1').count():raise ValueError('Existing immutable identity conflict')
                batch.sparkSession.sql(f'MERGE INTO delta.`{target}` t USING shared_incoming i ON t.record_id=i.record_id WHEN NOT MATCHED THEN INSERT *')
                bounds=[r.asDict() for r in decoded.groupBy('topic','partition').agg(F.min('offset').alias('first'),F.max('offset').alias('last'),F.count('*').alias('deliveries')).collect()]
                result=dict(status='SHARED_KAFKA_BRONZE_BATCH_COMMITTED',epoch=int(epoch),contract_sha256=digest(contract),counts=counts,offsets=bounds,
                            bronze_version=latest_version(spark,target),delivery_version=latest_version(spark,delivery),application_id=spark.sparkContext.applicationId)
                files.write(receipt,result);print('SHARED_BRONZE_BATCH_OK '+json.dumps(result),flush=True)
            finally:decoded.unpersist()
        source.writeStream.foreachBatch(persist).option('checkpointLocation',root+'/checkpoint').trigger(availableNow=True).start().awaitTermination()
        print('SHARED_BRONZE_AVAILABLE_NOW_OK '+spark.sparkContext.applicationId,flush=True)
    finally:spark.stop()

if __name__=='__main__':main()
