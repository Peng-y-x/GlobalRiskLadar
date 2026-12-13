"""Bounded B09 parity runner. Production transforms never collect to the driver."""
import argparse
from datetime import date,datetime,timezone
import hashlib
import json
import math
from pathlib import Path
import sys
import time

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from pyspark.sql import SparkSession,functions as F,types as T
from grr.transform import spark_scoring as engine

DAILY_EXACT=['event_count','conflict_event_count','invalid_quad_class_count','invalid_goldstein_event_count','events_without_documents',
    'event_document_count','document_count','matched_mention_count','severity_event_count','severity_denominator','tone_document_count','tone_missing_document_count','data_complete']
DAILY_FLOAT=['severity_numerator','tone_sum','volume_raw','severity_raw','tone_raw']
BASELINE_EXACT=['observed_history_days','valid_days','missing_calendar_days','ineligible_history_days','current_support_eligible','quality_reasons','valid_history_days']
BASELINE_FLOAT=['current_raw','mean','sample_sd','z_value']
RISK_EXACT=['component_mask','missing_components','score_status','threshold_observed_days','threshold_valid_days','threshold_missing_calendar_days',
    'threshold_ineligible_days','threshold_order_statistic_rank','threshold_status','reference_crossing','quality_reasons','alerts_enabled']
RISK_FLOAT=['u','score','threshold','contributions']
FEATURE_SCHEMA='observation_id string, feature_id string, data_mode string, region_kind string, region_id string, feature_day date, day int, known timestamp, data_complete boolean, event_count long, conflict_event_count long, invalid_quad_class_count long, invalid_goldstein_event_count long, events_without_documents long, event_document_count long, document_count long, matched_mention_count long, severity_event_count long, severity_document_count long, severity_numerator double, severity_denominator long, tone_sum double, tone_document_count long, tone_missing_document_count long, volume_raw double, severity_raw double, tone_raw double, latest_input_available_at timestamp, gkg_raw double, gkg_article_count long, gkg_enabled boolean'
BASELINE_SCHEMA='observation_id string, feature_id string, data_mode string, region_kind string, region_id string, feature_day date, day int, known timestamp, component string, current_raw double, valid_days long, current_support_eligible boolean, quality_reasons array<string>, z_value double, event_count long, document_count long, severity_event_count long, severity_document_count long, tone_document_count long, gkg_article_count long'


from grr.transform.spark_parity import normalized,compare_rows


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--bundle',type=Path,required=True);parser.add_argument('--input-uri',required=True)
    parser.add_argument('--output-uri',required=True);parser.add_argument('--report',type=Path,required=True)
    parser.add_argument('--source-archive',type=Path,required=True);parser.add_argument('--source-archive-sha256',required=True)
    args=parser.parse_args();context=json.loads((args.bundle/'bundle_context.json').read_text());policy=json.loads((args.bundle/'risk_policy.json').read_text())
    started=time.monotonic();timings={};checks={};outputs=[]
    spark=SparkSession.builder.appName('grr-b09-native-scoring-parity').config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','4').getOrCreate()
    spark.sparkContext.setLogLevel('WARN');jvm=spark._jvm;conf=spark.sparkContext._jsc.hadoopConfiguration()
    fs=jvm.org.apache.hadoop.fs.Path(args.output_uri).getFileSystem(conf)

    def read_bytes(uri):
        file_fs=jvm.org.apache.hadoop.fs.Path(uri).getFileSystem(conf);stream=file_fs.open(jvm.org.apache.hadoop.fs.Path(uri))
        try:
            data=jvm.org.apache.commons.io.IOUtils.toByteArray(stream)
            try:return bytes(data)
            except ValueError:return bytes(int(value)&255 for value in data)
        finally:stream.close()

    def write_json(uri,value):
        stream=fs.create(jvm.org.apache.hadoop.fs.Path(uri),False)
        try:stream.write(bytearray((json.dumps(value,sort_keys=True,allow_nan=False)+'\n').encode()))
        finally:stream.close()

    def checkpoint(name,data):
        begin=time.monotonic();data=data.localCheckpoint(eager=True);n=data.count();timings[name]=dict(seconds=time.monotonic()-begin,rows=n);return data

    def expected(name):return [json.loads(line) for line in (args.bundle/'expected'/name).read_text().splitlines()]

    def bounded(data):
        rows=data.limit(10001).collect()
        if len(rows)>10000:raise ValueError('Bounded parity collection limit exceeded')
        return [normalized(row) for row in rows]

    def check(label,data,filename,kind):
        exp=expected(filename)
        if kind=='features':keys=['region_kind','region_id','feature_day'];exact=DAILY_EXACT;floats=DAILY_FLOAT
        elif kind=='baselines':keys=['region_kind','region_id','feature_day','component'];exact=BASELINE_EXACT;floats=BASELINE_FLOAT
        else:
            keys=['region_kind','region_id','feature_day','variant'];exact=RISK_EXACT;floats=RISK_FLOAT
            exp=[dict(row,contributions=[d['contribution_to_u'] for d in row['drivers']]) for row in exp]
        checks[label]=compare_rows(exp,bounded(data),keys,exact,floats)

    def publish(case,name,data,mode):
        # Drop transient maps used to calculate the public driver/status columns.
        data=data.drop('_z','_reasons','eligible_value','support_reasons')
        data=data.withColumn('release_id',F.lit(context['release_id'])).withColumn('run_id',F.lit(context['run_id'])).withColumn('data_mode',F.lit(mode))
        data=data.withColumn('methodology_status',F.lit('draft_not_frozen')).withColumn('publication_scope',F.lit('private_reference')).withColumn('b09_schema_version',F.lit('grr.spark.'+name+'.v1.proposed'))
        data=data.withColumn('alerts_enabled',F.lit(False)).withColumn('input_silver_manifest_sha256',F.lit(context['silver_manifest_sha256']))
        data=data.withColumn('baseline_policy_sha256',F.lit(policy['baseline_policy_sha256'])).withColumn('risk_policy_sha256',F.lit(hashlib.sha256(json.dumps(policy,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()))
        uri=args.output_uri+'/'+case+'/'+name
        data.repartition(4,'feature_day').write.mode('errorifexists').partitionBy('feature_day').parquet(uri)
        restored=spark.read.parquet(uri)
        # Read persisted typed data, not only the producer's cached frame.
        if data.count()!=restored.count() or data.exceptAll(restored.select(data.columns)).limit(1).count() or restored.select(data.columns).exceptAll(data).limit(1).count():
            raise ValueError('Persisted Parquet logical readback mismatch: '+case+'/'+name)
        outputs.append(dict(case=case,dataset=name,uri=uri,format='parquet',delta_version=None,rows=restored.count(),data_mode=mode,schema=restored.schema.jsonValue(),partition_by=['feature_day'],readback='passed'))
        return restored

    def in_window(data,bounds):return data.where((F.col('feature_day')>=F.to_date(F.lit(bounds['start'])))&(F.col('feature_day')<F.to_date(F.lit(bounds['end'])))&(F.col('known')<=F.to_timestamp(F.lit(bounds['cutoff']))))

    def target_versions(data,bounds,extra=()):
        return engine._latest(in_window(data,bounds),engine.KEYS+['feature_day']+list(extra),['known','feature_id','observation_id'])

    def pipeline(case,features,bounds,mode):
        features=checkpoint(case+'_features',features)
        core=checkpoint(case+'_core_baselines',engine.calendar_baselines(engine.core_components(features)))
        p_components=checkpoint(case+'_persistence_raw',engine.persistence_components(features,core))
        p=checkpoint(case+'_persistence_baselines',engine.calendar_baselines(p_components))
        baselines=checkpoint(case+'_all_baselines',core.unionByName(p,allowMissingColumns=True))
        raw=checkpoint(case+'_raw_scores',engine.risk_values(baselines,policy))
        scores=checkpoint(case+'_thresholds',engine.daily_thresholds(raw))
        selected_features=target_versions(features,bounds);selected_baselines=target_versions(baselines,bounds,['component']);selected_scores=target_versions(scores,bounds,['variant'])
        support_source=args.bundle/'inputs'/('real_flat_features.jsonl' if case=='real' else 'fixture_flat_features.jsonl')
        support_expected=[json.loads(line) for line in support_source.read_text().splitlines()]
        support_expected=[r for r in support_expected if bounds['start'][:10]<=r['feature_day']<bounds['end'][:10]]
        checks[case+'_distinct_severity_document_support']=compare_rows(support_expected,bounded(selected_features),engine.KEYS+['feature_day'],['severity_document_count'],[])
        check(case+'_features',selected_features,case+'_features.jsonl','features')
        check(case+'_baselines',selected_baselines,case+'_baselines.jsonl','baselines')
        check(case+'_scores',selected_scores,case+'_scores.jsonl','scores')
        publish(case,'region_features',selected_features,mode);publish(case,'baselines',selected_baselines,mode);publish(case,'risk_scores',selected_scores,mode)
        comparisons=selected_scores.groupBy(*engine.KEYS,'feature_day').agg(
            F.max(F.when(F.col('variant')=='core',F.col('score'))).alias('core_score'),F.max(F.when(F.col('variant')=='gkg',F.col('score'))).alias('gkg_score'))
        comparisons=comparisons.withColumn('both_scores_eligible',F.col('core_score').isNotNull()&F.col('gkg_score').isNotNull())
        if case=='real':comparisons=comparisons.join(coverage.select(*engine.KEYS,'feature_day','region_article_count','theme_evaluable_count'),engine.KEYS+['feature_day'],'left')
        publish(case,'variant_comparison',comparisons,mode)

    try:
        archive_raw=args.source_archive.read_bytes()
        if hashlib.sha256(archive_raw).hexdigest()!=args.source_archive_sha256:raise ValueError('Producer code/input archive changed')
        implementation=json.loads((args.bundle.parent/'implementation.json').read_text())
        for relative,expected_sha in implementation['files_sha256'].items():
            if hashlib.sha256((args.bundle.parent/relative).read_bytes()).hexdigest()!=expected_sha:raise ValueError('Producer implementation changed: '+relative)
        root_path=jvm.org.apache.hadoop.fs.Path(args.output_uri)
        if fs.exists(root_path):raise ValueError('Refusing existing release URI')
        fs.mkdirs(root_path);fs.setPermission(root_path,jvm.org.apache.hadoop.fs.permission.FsPermission('700'))
        source=context['silver_hdfs'];raw_manifest=read_bytes(source+'/release.json');manifest=json.loads(raw_manifest)
        if hashlib.sha256(raw_manifest).hexdigest()!=context['silver_manifest_sha256'] or read_bytes(source+'/_SUCCESS').decode().strip()!=context['silver_manifest_sha256']:
            raise ValueError('Frozen HDFS Silver release differs')
        for relative,receipt in manifest['files'].items():
            content=read_bytes(source+'/'+relative)
            if len(content)!=receipt['bytes'] or hashlib.sha256(content).hexdigest()!=receipt['sha256']:raise ValueError('Silver file digest mismatch: '+relative)
        entries={item['dataset']:item for item in manifest['outputs']}
        assoc=spark.read.schema('document_id string, region_kind string, region_id string, feature_day date, approved_theme_match boolean').json(args.input_uri+'/gkg_associations.jsonl')
        coverage=checkpoint('gkg_coverage',engine.gkg_coverage(assoc));exp=expected('gkg_coverage.jsonl')
        checks['gkg_coverage']=compare_rows(exp,bounded(coverage),engine.KEYS+['feature_day'],['region_article_count','theme_evaluable_count'],[])
        if coverage.where('gkg_raw IS NOT NULL').limit(1).count():raise ValueError('Pending GKG dictionary unexpectedly enabled a signal')
        events=spark.read.parquet(source+'/'+entries['events']['uri']);mentions=spark.read.parquet(source+'/'+entries['mentions']['uri']);assignments=spark.read.parquet(source+'/'+entries['event_regions']['uri'])
        actual_features=engine.daily_features(events,mentions,assignments,**context['real'],complete=False,data_mode='real')
        pipeline('real',actual_features,context['real'],'real')
        # Same production transforms, with invented complete-day histories clearly separated.
        synthetic=spark.read.schema(FEATURE_SCHEMA).json(args.input_uri+'/fixture_flat_features.jsonl')
        pipeline('fixture',synthetic,context['fixture'],'fixture')
        for case in ('handbook','shared-document'):
            e=spark.read.schema('event_key string, observation_id string, record_id string, available_at timestamp, goldstein double, quad_class long, event_occurrence_day date').json(args.input_uri+'/'+case+'_events.jsonl')
            m=spark.read.schema('event_key string, observation_id string, record_id string, available_at timestamp, document_id string, tone double').json(args.input_uri+'/'+case+'_mentions.jsonl')
            a=spark.read.schema('observation_id string, region_kind string, region_id string').json(args.input_uri+'/'+case+'_assignments.jsonl')
            data=checkpoint(case+'_daily',engine.daily_features(e,m,a,**context['golden'],complete=True,data_mode='fixture'))
            check(case+'_features',data,case+'_features.jsonl','features');publish(case,'region_features',data,'fixture')
        golden=spark.read.schema(BASELINE_SCHEMA).json(args.input_uri+'/golden_baselines.jsonl')
        golden_scores=checkpoint('golden_scores',engine.daily_thresholds(checkpoint('golden_raw_scores',engine.risk_values(golden,policy))))
        golden_scores=target_versions(golden_scores,context['golden'],['variant']);check('golden_scores',golden_scores,'golden_scores.jsonl','scores');publish('golden','risk_scores',golden_scores,'fixture')
        publish('real','gkg_coverage',coverage,'real')
        # Preserve the exact executable code and benchmark inputs with this release.
        fs.mkdirs(jvm.org.apache.hadoop.fs.Path(args.output_uri+'/provenance'))
        fs.copyFromLocalFile(False,False,jvm.org.apache.hadoop.fs.Path(str(args.source_archive)),jvm.org.apache.hadoop.fs.Path(args.output_uri+'/provenance/code-and-input.zip'))
        # Freeze exact persisted-file inventories and hashes for a later process.
        file_receipts={}
        files=fs.listFiles(root_path,True)
        while files.hasNext():
            item=files.next();uri=item.getPath().toString();content=read_bytes(uri)
            file_receipts[uri]=dict(bytes=len(content),sha256=hashlib.sha256(content).hexdigest())
        report=dict(status='B09_SPARK_PARITY_OK',application_id=spark.sparkContext.applicationId,spark_version=spark.version,python_version=sys.version,
            release_id=context['release_id'],run_id=context['run_id'],output_uri=args.output_uri,input_lineage=context['lineage'],
            publication_scope='private_reference',methodology_status='draft_not_frozen',alerts_enabled=False,data_complete=False,
            checks=checks,timings=timings,runtime_seconds=time.monotonic()-started,outputs=outputs,files=file_receipts,
            implementation=implementation,source_archive_sha256=args.source_archive_sha256,
            limitations=['real release covers 15 minutes only','synthetic history is correctness-only','GKG actual theme approval and formal calibration pending','peer account acceptance pending'])
        write_json(args.output_uri+'/candidate_release.json',report)
        args.report.write_text(json.dumps(report,sort_keys=True,indent=2)+'\n')
        print(json.dumps(dict(status=report['status'],application_id=report['application_id'],output_uri=args.output_uri,checks=checks,runtime_seconds=report['runtime_seconds']),sort_keys=True));sys.stdout.flush()
    finally:spark.stop()


if __name__=='__main__':main()
