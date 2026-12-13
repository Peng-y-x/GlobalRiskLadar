"""B10 Bronze CDF -> distributed typed state -> native rolling scores.

Use a dedicated root/checkpoint per query. Consumers read only completed batch
receipts, then the exact Delta versions they name. No global serving pointer or
formal alert is published. Upstream owns Kafka decoding and immutable Bronze.
"""
import argparse
from datetime import datetime,timezone,timedelta
import hashlib
import json
from pathlib import Path
import re
import sys
import uuid

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from pyspark.sql import SparkSession,functions as F,types as T
from grr.transform.as_of import canonical,digest,instant,utc
from grr.transform.intraday import load_resources,check_snapshot,endpoint
from grr.transform.daily_features import coverage_intervals,complete_day
from grr.transform.spark_intraday import rolling_statistics,score_statistics

PARSED_SCHEMA='accepted boolean, observation_id string, record_id string, payload_sha256 string, input_release_id string, input_delta_version long, feed string, available_at timestamp, event_key string, event_id string, event_occurrence_day string, quad_class int, goldstein double, document_id string, tone double, typed_json string, assignments array<struct<region_kind:string,region_id:string>>, quarantine_json string, raw_payload binary'
SNAPSHOT_SCHEMA='region_kind string, region_id string, utc_slot string, target_endpoint timestamp, available_at timestamp, snapshot_id string, V_mean double, V_sd double, V_n long, S_mean double, S_sd double, S_n long, T_mean double, T_sd double, T_n long, P_z double, P_day string'


def parse_partition(rows,source_uri,resources,query_id):
    from grr.transform.stream_records import project_bronze
    for row in rows:yield project_bronze(row.asDict(recursive=True),source_uri=source_uri,resources=resources[:3],release_id=query_id,run_id=query_id,data_mode=resources[3])


def flatten_snapshot(rows,resources,data_mode):
    from grr.transform.intraday import check_snapshot
    from grr.transform.as_of import instant
    for raw in rows:
        row=json.loads(raw['snapshot_json']);check_snapshot(row,resources)
        if row['data_mode']!=data_mode:raise ValueError('Snapshot/source data modes differ')
        result={k:row[k] for k in ('region_kind','region_id','utc_slot','snapshot_id')}
        result.update(target_endpoint=instant(row['target_endpoint']),available_at=instant(row['available_at']),P_z=row['persistence_z'],P_day=row['persistence_day'])
        for c in 'VST':result.update({c+'_mean':row['statistics'][c]['mean'],c+'_sd':row['statistics'][c]['sample_sd'],c+'_n':row['statistics'][c]['valid_days']})
        yield result


class Files:
    def __init__(self,spark):self.spark=spark;self.jvm=spark._jvm;self.conf=spark.sparkContext._jsc.hadoopConfiguration()
    def path(self,path):return self.jvm.org.apache.hadoop.fs.Path(path)
    def fs(self,path):return self.path(path).getFileSystem(self.conf)
    def exists(self,path):return self.fs(path).exists(self.path(path))
    def read(self,path):
        stream=self.fs(path).open(self.path(path))
        try:
            data=self.jvm.org.apache.commons.io.IOUtils.toByteArray(stream)
            try:return bytes(data)
            except ValueError:return bytes(int(v)&255 for v in data)
        finally:stream.close()
    def json(self,path):return json.loads(self.read(path).decode('utf-8'))
    def write(self,path,row):
        payload=(canonical(row)+'\n').encode('utf-8')
        if self.exists(path):
            if self.read(path)!=payload:raise ValueError('Immutable query metadata changed: '+path)
            return
        temp=path+'.pending-'+uuid.uuid4().hex;fs=self.fs(path);stream=fs.create(self.path(temp),False)
        try:stream.write(bytearray(payload))
        finally:stream.close()
        if not fs.rename(self.path(temp),self.path(path)):raise ValueError('Atomic metadata publication failed')


def latest_version(spark,path):return int(spark.sql(f'DESCRIBE HISTORY delta.`{path}`').select('version').head()[0])


def execute(spark,args):
    root=args.root.rstrip('/');source=args.bronze_uri.rstrip('/')
    for path in (root,source,args.snapshot_uri):
        if path and (not re.fullmatch(r'(?:hdfs://[A-Za-z0-9.:-]*)?/[A-Za-z0-9_./=-]+',path) or '..' in path.split('/')):raise ValueError('Dedicated safe absolute storage paths required')
    resources=load_resources(args.project);policy_sha=digest(resources[0]);files=Files(spark)
    spark.sparkContext.setCheckpointDir(root+'/work_checkpoints')
    files.fs(root).mkdirs(files.path(root));files.fs(root).setPermission(files.path(root),spark._jvm.org.apache.hadoop.fs.permission.FsPermission('700'))
    coverage=json.loads(args.coverage.read_text(encoding='utf-8')) if args.coverage else dict(intervals=[],evidence='No complete source interval supplied',complete_claim_allowed=False)
    intervals=coverage_intervals(coverage)
    replay=json.loads(args.endpoints.read_text(encoding='utf-8')) if args.endpoints else None
    if replay is not None and (not replay or len(replay)>96 or [endpoint(v) for v in replay]!=sorted(set(endpoint(v) for v in replay))):raise ValueError('One to 96 ordered replay endpoints required')
    if not replay and args.data_mode!='real':raise ValueError('Historical replay/fixture input requires explicit source-time endpoints')
    contract=dict(version='grr.stream_bridge.v1.proposed',query_id=args.query_id,root=root,bronze_uri=source,
        snapshot_uri=args.snapshot_uri,data_mode=args.data_mode,clock='reference_replay' if replay else 'operational_UTC',
        replay_endpoints=replay,intraday_policy_sha256=policy_sha,coverage=coverage,code_archive_sha256=args.code_sha256,
        state='dedicated query; one active coordinator; preserve checkpoint and transaction namespace together',bounded_operational_poll=args.available_now,alerts_enabled=False)
    files.write(root+'/query_contract.json',contract);contract_sha=digest(contract)
    state=root+'/typed_observations';audit=root+'/parse_audit';scores=root+'/risk_scores'
    if not files.exists(state+'/_delta_log'):spark.createDataFrame([],PARSED_SCHEMA).write.format('delta').mode('errorifexists').save(state)
    def append(data,path,epoch,kind):
        data.write.format('delta').mode('append').option('txnAppId',root+'/'+kind+'/v1').option('txnVersion',epoch).save(path)
    def persist(batch,epoch):
        committed=root+'/commits/'+str(epoch).zfill(20)+'.json'
        if files.exists(committed):
            if files.json(committed)['contract_sha256']!=contract_sha:raise ValueError('Committed batch contract changed')
            return
        data=batch.where(~F.col('_is_tick'))
        if data.where(F.col('_change_type')!='insert').limit(1).count():raise ValueError('Bronze mutation requires B11 restatement; stream stopped')
        if replay and not data.limit(1).count():return
        if not replay and args.data_mode=='fixture':raise ValueError('Fixture input requires explicit replay endpoints')
        plan_path=root+'/plans/'+str(epoch).zfill(20)+'.json'
        if files.exists(plan_path):plan=files.json(plan_path)
        else:
            now=datetime.now(timezone.utc);end=now.replace(minute=now.minute//15*15,second=0,microsecond=0)
            plan=dict(epoch=int(epoch),contract_sha256=contract_sha,clock_cutoff=utc(now),endpoints=replay or [utc(end)],
                snapshot_version=latest_version(spark,args.snapshot_uri) if args.snapshot_uri else None)
            files.write(plan_path,plan)
        if plan['contract_sha256']!=contract_sha:raise ValueError('Micro-batch plan contract changed')
        # Python parsing/geography runs on Spark partitions. Scoring stays native.
        worker_resources=(*resources,args.data_mode)
        parsed=spark.createDataFrame(data.rdd.mapPartitions(lambda rows:parse_partition(rows,source,worker_resources,args.query_id)),PARSED_SCHEMA).cache()
        try:
            n=parsed.count();append(parsed,audit,epoch,'parse_audit')
            accepted=parsed.where('accepted')
            if accepted.groupBy('observation_id').agg(F.countDistinct(F.struct('payload_sha256','typed_json')).alias('_n')).where('_n>1').limit(1).count():raise ValueError('Within-batch immutable observation conflict')
            incoming=accepted.dropDuplicates(['observation_id']).cache()
            incoming.createOrReplaceTempView('grr_stream_incoming')
            if spark.sql(f"SELECT 1 FROM grr_stream_incoming i JOIN delta.`{state}` o ON i.observation_id=o.observation_id WHERE i.payload_sha256<>o.payload_sha256 OR i.typed_json<>o.typed_json LIMIT 1").count():raise ValueError('Immutable typed observation conflict')
            spark.sql(f'MERGE INTO delta.`{state}` o USING grr_stream_incoming i ON o.observation_id=i.observation_id WHEN NOT MATCHED THEN INSERT *')
            incoming.unpersist()
            receipt_path=root+'/state_receipts/'+str(epoch).zfill(20)+'.json'
            if not files.exists(receipt_path):files.write(receipt_path,dict(version=latest_version(spark,state),epoch=int(epoch)))
            state_version=files.json(receipt_path)['version']
            observations=spark.read.format('delta').option('versionAsOf',state_version).load(state)
            if args.snapshot_uri:
                snapshot_data=spark.read.format('delta').option('versionAsOf',plan['snapshot_version']).load(args.snapshot_uri)
                snapshots=spark.createDataFrame(snapshot_data.rdd.mapPartitions(lambda rows:flatten_snapshot(rows,resources,args.data_mode)),SNAPSHOT_SCHEMA)
            else:snapshots=spark.createDataFrame([],SNAPSHOT_SCHEMA)
            outputs=[]
            for end in plan['endpoints']:
                t=endpoint(end);cutoff=end if replay else plan['clock_cutoff']
                complete=complete_day(intervals,t-timedelta(days=1),t,instant(cutoff),coverage['complete_claim_allowed'])
                feature=rolling_statistics(observations,end=end,cutoff=cutoff,complete=complete)
                # Cut the repeated join graph before scoring and before combining
                # endpoints. These are durable distributed work checkpoints;
                # the final immutable receipt remains the publication boundary.
                feature=feature.checkpoint(eager=True)
                feature=feature.withColumn('feature_id',F.sha2(F.concat(F.lit(policy_sha),F.col('feature_id')),256))
                output=score_statistics(feature,snapshots).withColumn('query_id',F.lit(args.query_id)).withColumn('epoch',F.lit(int(epoch)).cast('long'))
                output=output.withColumn('intraday_policy_sha256',F.lit(policy_sha)).withColumn('data_mode',F.lit(args.data_mode)).withColumn('source_state_version',F.lit(state_version))
                output=output.withColumn('quality_reasons',F.array_sort(F.array_distinct(F.concat(
                    F.array(F.lit('intraday_provisional'),F.lit('methodology_not_frozen'),F.lit('same_slot_threshold_not_calibrated')),
                    F.when(F.col('baseline_status')!='fresh',F.array(F.concat(F.lit('baseline_'),F.col('baseline_status')))).otherwise(F.expr('cast(array() as array<string>)')),
                    F.when(~F.col('data_complete'),F.array(F.lit('incomplete_window_coverage'))).otherwise(F.expr('cast(array() as array<string>)'))))))
                outputs.append(output.checkpoint(eager=True))
                print('GRR_STREAM_ENDPOINT_READY '+end,flush=True)
            result=outputs[0]
            for output in outputs[1:]:result=result.unionByName(output)
            result=result.cache();rows=result.count();append(result,scores,epoch,'risk_scores');result.unpersist()
            if args.fail_after_scores and rows>0:raise RuntimeError('GRR_DRILL_POST_SCORE_PRE_COMMIT')
            receipt=dict(status='STREAM_BATCH_COMMITTED',epoch=int(epoch),query_id=args.query_id,contract_sha256=contract_sha,
                source_uri=source,source_input_rows=n,source_state_version=state_version,snapshot_version=plan['snapshot_version'],
                audit_version=latest_version(spark,audit),scores_version=latest_version(spark,scores),score_rows=rows,
                clock_cutoff=plan['clock_cutoff'],endpoints=plan['endpoints'],application_id=spark.sparkContext.applicationId,
                format='delta',alerts_enabled=False,provisional=True)
            files.write(committed,receipt);print('GRR_STREAM_BATCH_OK '+json.dumps(receipt,sort_keys=True),flush=True)
        finally:parsed.unpersist()
    stream=spark.readStream.format('delta').option('readChangeFeed','true').option('startingVersion',args.starting_version).load(source).withColumn('_is_tick',F.lit(False))
    if not replay and not args.available_now:
        ticks=spark.readStream.format('rate').option('rowsPerSecond',1).load().select(F.lit(True).alias('_is_tick'))
        stream=stream.unionByName(ticks,allowMissingColumns=True)
    writer=stream.writeStream.foreachBatch(persist).option('checkpointLocation',root+'/checkpoint')
    query=writer.trigger(availableNow=True).start() if replay or args.available_now else writer.trigger(processingTime=args.processing_time).start()
    query.awaitTermination()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('root','bronze-uri','query-id','code-sha256'):p.add_argument('--'+name,required=True)
    p.add_argument('--project',type=Path,default=ROOT);p.add_argument('--snapshot-uri');p.add_argument('--coverage',type=Path);p.add_argument('--endpoints',type=Path)
    p.add_argument('--data-mode',choices=['real','replay','fixture'],required=True);p.add_argument('--starting-version',type=int,default=0)
    p.add_argument('--available-now',action='store_true');p.add_argument('--processing-time',default='15 minutes');p.add_argument('--fail-after-scores',action='store_true');a=p.parse_args()
    if not re.fullmatch('[0-9a-f]{64}',a.code_sha256):raise ValueError('Exact deployed code archive digest required')
    spark=SparkSession.builder.appName('grr-b10-cdf-native-bridge').config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','2').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    try:execute(spark,a)
    finally:spark.stop()

if __name__=='__main__':main()
