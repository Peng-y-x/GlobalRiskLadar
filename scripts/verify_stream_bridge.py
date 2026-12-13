"""Independent Spark consumer for committed B10 streaming versions and parity."""
import argparse
import json
import math
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
from pyspark.sql import SparkSession,functions as F
from run_stream_bridge import Files,SNAPSHOT_SCHEMA
from grr.transform.as_of import digest
from grr.transform.spark_parity import normalized
from grr.transform.spark_intraday import score_statistics


def check(ok,message):
    if not ok:raise ValueError(message)


def verify(spark,args):
    files=Files(spark);folder=args.root+'/commits';contract=files.json(args.root+'/query_contract.json')
    receipts=[files.json(s.getPath().toString()) for s in files.fs(folder).listStatus(files.path(folder)) if s.getPath().getName().endswith('.json')]
    check(bool(receipts),'No completed streaming batch');receipts.sort(key=lambda r:r['epoch'])
    parts=[]
    for receipt in receipts:
        check(receipt['contract_sha256']==digest(contract),'Receipt contract mismatch')
        scores=spark.read.format('delta').option('versionAsOf',receipt['scores_version']).load(args.root+'/risk_scores').where(F.col('epoch')==receipt['epoch'])
        check(scores.count()==receipt['score_rows'],'Committed score count mismatch');parts.append(scores)
    data=parts[0]
    for part in parts[1:]:data=data.unionByName(part)
    keys=['query_id','epoch','region_kind','region_id','window_end']
    check(not data.groupBy(*keys).count().where('count<>1').limit(1).count(),'Duplicate committed score key')
    check(not data.where('alerts_enabled OR NOT provisional OR threshold IS NOT NULL OR reference_crossing IS NOT NULL').limit(1).count(),'Formal/daily threshold leak')
    rows=[normalized(row) for row in data.limit(10001).collect()];check(len(rows)<=10000,'Bounded consumer scope exceeded')
    expected=[json.loads(t) for t in args.expected_scores.read_text(encoding='utf-8').splitlines()]
    check(len(rows)==len(expected),'Committed retry/empty-source duplication changed score count')
    key=lambda r:(r['region_kind'],r['region_id'],r['window_end'])
    a={key(r):r for r in rows};b={key(r):r for r in expected};check(set(a)==set(b),'Reference/native rolling keys differ')
    for k in a:
        for name in ('score','threshold','reference_crossing','baseline_status','data_complete'):
            check(a[k][name]==b[k][name],'Reference/native status mismatch: '+name)
        for name in ('event_count','document_count','severity_event_count','severity_document_count','tone_document_count'):
            check(a[k][name]==b[k]['support'][name],'Reference/native support mismatch: '+name)
    last=receipts[-1];typed=spark.read.format('delta').option('versionAsOf',last['source_state_version']).load(args.root+'/typed_observations')
    check(typed.count()==100,'Canonical accepted state should have 100 observations')
    audit=spark.read.format('delta').option('versionAsOf',last['audit_version']).load(args.root+'/parse_audit')
    check(not audit.where('NOT accepted').limit(1).count(),'Unexpected B01 rejects')
    bronze=spark.read.format('delta').load(args.bronze_root+'/bronze_records')
    delivery=spark.read.format('delta').load(args.bronze_root+'/deliveries')
    check(bronze.count()==100 and delivery.count()==120,'Kafka resend/duplicate reconciliation mismatch')
    check(not delivery.where('reason IS NOT NULL').limit(1).count(),'Unexpected Kafka transport quarantine')
    expected_offsets={'events':60,'mentions':60}
    for feed,n in expected_offsets.items():
        d=delivery.where(F.col('topic').endswith('-'+feed))
        check(d.count()==n and d.select('partition','offset').distinct().count()==n,'Kafka offset duplicate/gap')
        bounds=d.agg(F.min('offset'),F.max('offset'),F.max('partition')).first()
        check(tuple(bounds)==(0,n-1,0),'Kafka offset range mismatch')
    # Independent scalar golden cases for native scoring; fixture-only DF, not real history.
    feature_schema='region_kind string,region_id string,feature_id string,window_start timestamp,window_end timestamp,as_of_cutoff timestamp,utc_slot string,window_kind string,data_complete boolean,event_count long,document_count long,severity_event_count long,severity_document_count long,tone_document_count long,volume_raw double,severity_raw double,tone_raw double'
    from datetime import datetime,timezone,timedelta
    t=datetime(2026,11,29,tzinfo=timezone.utc)
    features=[];snaps=[]
    for region in ['GB','US','CA','FR','DE','IT']:
        features.append(dict(region_kind='country',region_id=region,feature_id='fixture-'+region,window_start=t-timedelta(days=1),window_end=t,as_of_cutoff=t,
            utc_slot='00:00',window_kind='rolling_24h',data_complete=True,event_count=100,document_count=20,severity_event_count=100,severity_document_count=20,tone_document_count=20,
            volume_raw=0.5,severity_raw=2.0,tone_raw=2.0))
        if region=='CA':continue
        snap=dict(region_kind='country',region_id=region,utc_slot='00:00',target_endpoint=t-timedelta(days=1) if region=='US' else t,
            available_at=t+timedelta(minutes=15) if region=='DE' else t,snapshot_id='fixture-snapshot-'+region,
            V_mean=0.2 if region=='FR' else 0.5,V_sd=0.0,V_n=90,S_mean=2.0,S_sd=0.0,S_n=90,T_mean=2.0,T_sd=0.0,T_n=90,P_z=0.0,P_day='2026-11-28')
        if region=='IT':snap.update(V_mean=0.0,V_sd=0.5,S_mean=0.0,S_sd=1.0,T_mean=-1.0,T_sd=1.0,P_z=4.0)
        snaps.append(snap)
    fixture={r['region_id']:r.asDict() for r in score_statistics(spark.createDataFrame(features,feature_schema),spark.createDataFrame(snaps,SNAPSHOT_SCHEMA)).collect()}
    check(fixture['GB']['score']==50.0,'Zero-driver score should equal 50')
    check(math.isclose(fixture['IT']['score'],100/(1+math.exp(-2.5)),abs_tol=1e-9,rel_tol=1e-9),'Native numeric score differs from independent scalar')
    check(fixture['US']['baseline_status']=='stale' and fixture['US']['score'] is None,'Stale snapshot was used')
    for region in ['CA','DE']:check(fixture[region]['baseline_status']=='missing' and fixture[region]['score'] is None,'Missing/future snapshot was used')
    check(fixture['FR']['score'] is None,'Zero-variance new value should stay null')
    result=dict(status='B10_KAFKA_CDF_NATIVE_STREAM_VERIFIED',application_id=spark.sparkContext.applicationId,
        completed_batches=len(receipts),committed_score_rows=len(rows),reference_rows=len(expected),accepted_typed_rows=100,
        bronze_rows=100,kafka_deliveries=120,duplicate_deliveries=20,quarantine=0,
        exact_reference_status_and_support=True,native_fixture_cases=6,native_zero_driver_score=50.0,
        snapshot_cases=['fresh','stale','missing','future_unavailable','zero_variance_new_value','independent_numeric_sigmoid'],
        pinned_receipts=receipts,format='delta',alerts_enabled=False,scope='private loopback Kafka; actual Spark Structured Streaming; source-clock replay',
        limitations=['Shared team broker deployment and peer accounts not tested','Real warm-up and same-slot calibration absent; formal alerts disabled'])
    args.report.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8');print('GRR_STREAM_READBACK_OK '+json.dumps(result),flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('root','bronze-root'):p.add_argument('--'+name,required=True)
    p.add_argument('--expected-scores',type=Path,required=True);p.add_argument('--report',type=Path,required=True);a=p.parse_args()
    spark=SparkSession.builder.appName('grr-independent-stream-consumer').config('spark.sql.session.timeZone','UTC').getOrCreate();spark.sparkContext.setLogLevel('WARN')
    try:verify(spark,a)
    finally:spark.stop()
