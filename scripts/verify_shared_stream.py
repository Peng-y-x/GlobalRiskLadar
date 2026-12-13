"""Fresh Spark check of private shared-Kafka ingestion and committed parser outputs."""
import argparse,json,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',required=True);p.add_argument('--report',type=Path,required=True);a=p.parse_args()
    from pyspark.sql import SparkSession,functions as F
    from run_stream_bridge import Files
    from grr.transform.as_of import digest
    spark=SparkSession.builder.appName('grr-shared-p2-independent-consumer').getOrCreate();spark.sparkContext.setLogLevel('WARN')
    try:
        files=Files(spark)
        def receipts(path):
            values=[files.json(x.getPath().toString()) for x in files.fs(path).listStatus(files.path(path)) if x.getPath().getName().endswith('.json')]
            if not values:raise ValueError('No committed input/output batches')
            return sorted(values,key=lambda x:x['epoch'])
        incoming=receipts(a.root+'/commits');last=incoming[-1]
        source=spark.read.format('delta').option('versionAsOf',last['bronze_version']).load(a.root+'/bronze_records')
        deliveries=spark.read.format('delta').option('versionAsOf',last['delivery_version']).load(a.root+'/deliveries')
        if source.where(~F.sha2('raw_payload',256).eqNullSafe(F.col('payload_sha256'))).limit(1).count():raise ValueError('Bronze raw payload SHA mismatch')
        n=source.count();transport=deliveries.count()
        if source.select('record_id').distinct().count()!=n:raise ValueError('Duplicate canonical source identity')
        if deliveries.select('topic','partition','offset').distinct().count()!=transport:raise ValueError('Duplicate transport offsets')
        if deliveries.where('reason IS NULL').select('record_id').distinct().count()!=n:raise ValueError('Transport-to-Bronze reconciliation failed')
        silver=a.root+'/silver';contract=files.json(silver+'/query_contract.json');outputs=receipts(silver+'/commits');last_out=outputs[-1]
        if any(x['contract_sha256']!=digest(contract) for x in outputs):raise ValueError('Parser receipt contract differs')
        typed=spark.read.format('delta').option('versionAsOf',last_out['source_state_version']).load(silver+'/typed_observations')
        audit=spark.read.format('delta').option('versionAsOf',last_out['audit_version']).load(silver+'/parse_audit')
        if audit.count()!=n:raise ValueError('Parser source count differs')
        accepted=audit.where('accepted').count();rejected=audit.where('NOT accepted').count()
        if typed.count()!=accepted or typed.select('observation_id').distinct().count()!=accepted:raise ValueError('Accepted typed identity reconciliation failed')
        if audit.join(source.select('record_id',F.col('payload_sha256').alias('source_sha')),'record_id','left').where(~F.col('payload_sha256').eqNullSafe(F.col('source_sha'))).limit(1).count():raise ValueError('Parsed source lineage differs')
        scores=[]
        for receipt in outputs:
            frame=spark.read.format('delta').option('versionAsOf',receipt['scores_version']).load(silver+'/risk_scores').where(F.col('epoch')==receipt['epoch'])
            if frame.count()!=receipt['score_rows']:raise ValueError('Committed score row count differs')
            scores.append(frame)
        values=scores[0]
        for frame in scores[1:]:values=values.unionByName(frame)
        if values.where('alerts_enabled OR NOT provisional OR threshold IS NOT NULL OR reference_crossing IS NOT NULL OR score IS NOT NULL').limit(1).count():raise ValueError('Unexpected live calibrated score/alert before live coverage and snapshot approval')
        if values.groupBy('query_id','epoch','region_kind','region_id','window_end').count().where('count<>1').limit(1).count():raise ValueError('Duplicate committed live output key')
        feed_counts=[x.asDict() for x in source.groupBy('feed').count().collect()]
        bounds=[x.asDict() for x in deliveries.groupBy('topic','partition').agg(F.min('offset').alias('first'),F.max('offset').alias('last'),F.count('*').alias('count')).collect()]
        result=dict(status='SHARED_KAFKA_PARSER_INDEPENDENT_CONSUMER_OK',root=a.root,application_id=spark.sparkContext.applicationId,
                    source_rows=n,deliveries=transport,feed_counts=feed_counts,transport_quarantined=deliveries.where('reason IS NOT NULL').count(),
                    parser_accepted=accepted,parser_quarantined=rejected,typed_rows=accepted,source_payload_sha256='all_match',offsets=bounds,
                    committed_ingest_batches=len(incoming),committed_parser_batches=len(outputs),score_status_rows=values.count(),
                    latest_bronze_version=last['bronze_version'],latest_state_version=last_out['source_state_version'],
                    latest_source_clock_endpoints=last_out['endpoints'],publication='ON_HOLD',provisional=True,alerts_enabled=False,
                    live_numeric_scores=0,live_calibration='No complete live coverage/snapshot registry supplied')
        files.write(a.root+'/consumer_checks/'+spark.sparkContext.applicationId+'.json',result)
        a.report.write_text(json.dumps(result,indent=2)+'\n');print('SHARED_STREAM_CONSUMER_OK '+json.dumps(result),flush=True)
    finally:spark.stop()

if __name__=='__main__':main()
