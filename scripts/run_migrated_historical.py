"""Restartable owner-private historical Bronze -> Silver -> daily core scoring.

The release allowlist pins Delta v0 add-file inventories. Raw rows stay on Spark
executors. Only bounded release metadata and reconciliation aggregates reach the
driver. No shared source, serving pointer or formal alert is modified.
"""
import argparse
from collections import defaultdict
from datetime import date,datetime,timedelta,timezone
import csv
import hashlib
import json
from pathlib import Path
import re
import sys
import time
import uuid

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from pyspark.sql import SparkSession,functions as F
from grr.transform import historical as engine,spark_scoring as reference
from grr.transform.as_of import digest
from run_stream_bridge import Files,PARSED_SCHEMA
from grr.transform.historical_recovery import BatchYield,CommitBudget,validate_reuse
from grr.transform.derived_gkg_json import encode,resource_fingerprint,ENCODING

SCHEMA=PARSED_SCHEMA+', file_id string, line_no long, source_day string, available_month string, geography_json string, gkg_parsed_json string, gkg_assignments array<struct<region_kind:string,region_id:string>>'


def emit(event,**values):print('GRR_HISTORY '+json.dumps(dict(event=event,at=datetime.now(timezone.utc).isoformat(),**values),sort_keys=True),flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for n in ('root','source','code-sha256'):p.add_argument('--'+n,required=True)
    p.add_argument('--closeout',type=Path,required=True);p.add_argument('--project',type=Path,default=ROOT);p.add_argument('--worker-project',default='grrproject')
    p.add_argument('--pilot',action='store_true');p.add_argument('--write-partitions',type=int,default=64)
    p.add_argument('--reuse-silver-root');p.add_argument('--max-new-commits',type=int,default=1);p.add_argument('--storage-catalog',required=True);a=p.parse_args()
    budget=CommitBudget(a.max_new_commits)
    if a.reuse_silver_root and (a.pilot or not re.fullmatch(r'/user/hk4469_nyu_edu/[A-Za-z0-9_./-]+',a.reuse_silver_root) or '..' in a.reuse_silver_root.split('/')):raise ValueError('Safe prior non-pilot owner root required')
    if not re.fullmatch(r'/user/hk4469_nyu_edu/[A-Za-z0-9_./-]+',a.root) or '..' in a.root.split('/'):raise ValueError('New owner-private output root required')
    if not re.fullmatch('[0-9a-f]{64}',a.code_sha256):raise ValueError('Exact deployed code hash required')
    spark=SparkSession.builder.appName('grr-historical-pilot' if a.pilot else 'grr-historical-full').config('spark.sql.session.timeZone','UTC').getOrCreate();spark.sparkContext.setLogLevel('WARN')
    files=Files(spark);root=a.root.rstrip('/');started=time.monotonic()
    def read(uri):return files.read(uri)
    def get(uri):return files.json(uri)
    def put(uri,obj):files.write(uri,obj)
    def exists(uri):return files.exists(uri)
    def inventory(uri):
        out=[];iterator=files.fs(uri).listFiles(files.path(uri),True)
        while iterator.hasNext():
            item=iterator.next();path=item.getPath().toString()
            if item.isFile() and path.endswith('.parquet'):out.append(dict(path=path,bytes=int(item.getLen())))
        return sorted(out,key=lambda x:x['path'])
    def save(label,data,partition=True):
        dest=root+'/attempts/'+label+'-'+uuid.uuid4().hex
        data=data.withColumn('history_run_id',F.lit(root.rsplit('/',1)[-1])).withColumn('methodology_status',F.lit('draft_not_frozen')).withColumn('alerts_enabled',F.lit(False))
        writer=data.repartition(a.write_partitions).write.mode('errorifexists')
        if partition and 'feature_day' in data.columns:
            data=data.withColumn('feature_month',F.date_format('feature_day','yyyy-MM'))
            data.repartition(a.write_partitions).write.mode('errorifexists').partitionBy('feature_month').parquet(dest)
        else:writer.parquet(dest)
        restored=spark.read.parquet(dest);n=restored.count();parts=inventory(dest)
        if not parts and n:raise ValueError('Missing persisted Parquet files')
        return restored,dict(uri=dest,rows=n,schema=restored.schema.jsonValue(),files=parts)
    def read_typed(receipts,month=None):
        paths=[f['path'] for item in receipts for f in item['files'] if month is None or '/available_month='+month+'/' in f['path']]
        if not paths:return None
        # Explicit file inventories and recursiveFileLookup disable inference
        # across independently committed attempt roots.
        data=spark.read.option('recursiveFileLookup','true').parquet(*paths)
        return data.withColumn('feed',F.regexp_extract(F.input_file_name(),r'/feed=([^/]+)/',1)).withColumn('available_month',F.regexp_extract(F.input_file_name(),r'/available_month=([^/]+)/',1))
    def closeout():
        checks={}
        for line in (a.closeout/'SHA256SUMS').read_text().splitlines():
            expected,name=line.split()
            if Path(name).name!=name:raise ValueError('Unsafe closeout hash filename')
            actual=hashlib.sha256((a.closeout/name).read_bytes()).hexdigest()
            if actual!=expected:raise ValueError('Closeout hash mismatch: '+name)
            checks[name]=actual
        rows=list(csv.DictReader((a.closeout/'releases.csv').open()))
        summary=json.loads((a.closeout/'summary.json').read_text())
        if len(rows)!=summary['release_count'] or sum(int(r['rows']) for r in rows)!=summary['total_rows']:raise ValueError('Allowlist summary reconciliation failed')
        if any(r['delta_version']!='0' for r in rows):raise ValueError('Only pinned Delta v0 snapshots supported')
        if len({(r['kind'],r['date_utc']) for r in rows})!=len(rows):raise ValueError('Duplicate allowlist release')
        return rows,summary,checks
    try:
        files.fs(root).mkdirs(files.path(root));files.fs(root).setPermission(files.path(root),spark._jvm.org.apache.hadoop.fs.permission.FsPermission('700'))
        rows,summary,checks=closeout()
        catalog=get(a.storage_catalog+'/contract.json');catalog_complete=get(a.storage_catalog+'/core-complete.json')
        original_contract=get('/user/hk4469_nyu_edu/global-risk-radar/historical/grr-history-recovery.BaVrMsfj/contract.json')
        original_plan=get('/user/hk4469_nyu_edu/global-risk-radar/historical/grr-history-recovery.BaVrMsfj/input_plan.json')
        if catalog_complete['rows']!=413017610 or catalog_complete['months']!=31 or catalog_complete['contract_sha256']!=digest(catalog):raise ValueError('Compressed core catalog incomplete')
        if original_contract['code_sha256']!='e93d3d1ba9931efe50d9e6c39e00d3d4b42fb66cf1cd2b97e50ecbbbee5292b6' or original_contract['source']!=a.source or catalog['source_contract_sha256']!=digest(original_contract):raise ValueError('Prior core computation changed')
        if original_plan['contract_sha256']!=digest(original_contract) or len(original_plan['inputs'])!=1189 or sum(r['rows'] for r in original_plan['inputs'])!=452939604:raise ValueError('Frozen source input plan changed')
        if a.pilot or a.reuse_silver_root:raise ValueError('This continuation adopts the verified full-core catalog')
        spark.sparkContext._jsc.hadoopConfiguration().set('parquet.compression.codec.zstd.level','9')
        contract=dict(version='grr.historical.v1.proposed',root=root,source=a.source,code_sha256=a.code_sha256,closeout_sha256=checks,
            pilot=a.pilot,source_version=0,source_clock='max provider slot and source timestamp; UTC day-end source cutoff',
            publication='private retrospective reference published now; no historical first-seen/publication claim',methodology_status='draft_not_frozen',alerts_enabled=False,
            storage_catalog=a.storage_catalog,storage_catalog_sha256=digest(catalog),source_input_plan_sha256=digest(original_plan),core_computation_code_sha256=original_contract['code_sha256'],new_output_codec='ZSTD',zstd_level=9,gkg_encoding=ENCODING,gkg_decoder_fingerprint=resource_fingerprint(a.project),max_new_commits=a.max_new_commits)
        put(root+'/contract.json',contract)
        if exists(root+'/_SUCCESS'):
            previous=get(root+'/release.json')
            if get(root+'/_SUCCESS')!={'release_sha256':digest(previous)} or previous['contract_sha256']!=digest(contract):raise ValueError('Existing completed release differs')
            emit('already_complete',root=root,status=previous['status']);return
        if a.pilot:
            from check_historical_math import verify
            math_check=verify(spark,a.project);put(root+'/math_parity.json',math_check);emit('math_parity_passed')
        if a.pilot:
            core=next(r for r in rows if r['kind']=='core' and r['date_utc']=='20240325')
            other=next(r for r in rows if r['kind']=='gkg' and r['date_utc']=='20240325');rows=[core,other]
        plan_path=root+'/input_plan.json'
        if exists(plan_path):plan=get(plan_path)
        else:
            plan=dict(contract_sha256=digest(contract),inputs=original_plan['inputs'],summary=summary,source_plan_sha256=digest(original_plan))
            put(plan_path,plan)
        if plan['contract_sha256']!=digest(contract):raise ValueError('Input plan contract changed')
        groups=defaultdict(list)
        for r in plan['inputs']:groups[(r['kind'],r['month'])].append(r)
        accepted_receipts={'core':[],'gkg':[]};rejected_days=set()
        def parse_group(kind,month,items):
            label='silver-'+kind+'-'+month;receipt=root+'/commits/'+label+'.json'
            if exists(receipt):return get(receipt)
            origin=None
            prior_path=a.reuse_silver_root+'/commits/'+label+'.json' if a.reuse_silver_root else None
            if prior_path and exists(prior_path):
                prior=get(prior_path);prior_contract=get(a.reuse_silver_root+'/contract.json')
                origin=validate_reuse(prior_contract,prior,source=a.source,closeout_sha256=checks,kind=kind,month=month,items=items,root=a.reuse_silver_root)
                for part in prior['files']:
                    if files.fs(part['path']).getFileStatus(files.path(part['path'])).getLen()!=part['bytes']:raise ValueError('Prior Silver file size changed')
                dest=prior['uri']
            else:
                paths=[f['path'] for r in items for f in r['files']]
                for item in items:
                    for part in item['files']:
                        if files.fs(part['path']).getFileStatus(files.path(part['path'])).getLen()!=part['bytes']:raise ValueError('Pinned raw source size changed')
                raw=spark.read.option('recursiveFileLookup','true').parquet(*paths)
                context=spark.createDataFrame([(r['release_id'],r['source_day'],r['bronze_uri']) for r in items],'release_id string, _source_day string, _source_uri string')
                raw=raw.join(F.broadcast(context),'release_id','left')
                if raw.where('_source_uri IS NULL').limit(1).count():raise ValueError('Input record not in immutable allowlist')
                worker=a.worker_project;run_id=root.rsplit('/',1)[-1]
                typed=spark.createDataFrame(raw.rdd.mapPartitions(lambda rows:engine.parse_partition(rows,worker,run_id)),SCHEMA)
                dest=root+'/attempts/'+label+'-'+uuid.uuid4().hex
                if kind!='gkg':raise ValueError('Core data must come from the verified compressed catalog')
                logical_schema=typed.schema.jsonValue()
                encode(typed).repartition(a.write_partitions).write.mode('errorifexists').option('compression','zstd').option('parquet.compression.codec.zstd.level','9').partitionBy('available_month','feed').parquet(dest)
            restored=spark.read.parquet(dest)
            reconciled=[r.asDict() for r in restored.groupBy('source_day').agg(F.count('*').alias('rows'),F.countDistinct('observation_id').alias('distinct_versions'),
                F.sum(F.when(~F.col('accepted'),1).otherwise(0)).alias('rejected')).collect()]
            expected={r['source_day']:r['rows'] for r in items}
            if {r['source_day']:r['rows'] for r in reconciled}!=expected or any(r['distinct_versions']!=r['rows'] for r in reconciled):raise ValueError('Silver daily count/identity reconciliation failed')
            expected_files=spark.createDataFrame([(f['file_id'],f['expected_rows']) for item in items for f in item['expected_files']],'file_id string, expected_rows long')
            ordered=F.sort_array(F.collect_list(F.struct('line_no','record_id','payload_sha256')))
            content=F.unhex(F.concat_ws('',F.transform(ordered,lambda r:F.concat(r['record_id'],r['payload_sha256']))))
            actual=restored.groupBy('file_id').agg(F.count('*').alias('count'),F.sha2(content,256).alias('actual_digest'))
            if actual.join(expected_files,'file_id','full').where('expected_rows IS NULL OR coalesce(count,0)<>expected_rows').limit(1).count():raise ValueError('Silver per-file reconciliation failed')
            metadata=spark.read.option('recursiveFileLookup','true').parquet(*[r['source_files_uri'] for r in items]).select('file_id',F.col('content_digest').alias('expected_digest'))
            verified=actual.join(metadata,'file_id','full')
            empty_digest=hashlib.sha256(b'').hexdigest()
            if verified.where(F.col('expected_digest').isNull()|(~F.col('expected_digest').rlike('^[0-9a-f]{64}$'))|(
                F.coalesce('actual_digest',F.lit(empty_digest))!=F.col('expected_digest'))).limit(1).count():raise ValueError('Original per-file content digest mismatch')
            counts=[r.asDict() for r in restored.groupBy('feed','accepted').count().collect()]
            record=dict(status='SILVER_COMMITTED',kind=kind,month=month,uri=dest,rows=sum(expected.values()),reconciliation=reconciled,feed_counts=counts,
                files=inventory(dest),schema=logical_schema,physical_schema=restored.schema.jsonValue(),storage_encoding=ENCODING,encoding_resource_fingerprint=resource_fingerprint(a.project),storage_codec='ZSTD',zstd_level=9,data_mode='real',original_file_content_digests='all_match',contract_sha256=digest(contract),prior_silver=origin)
            put(receipt,record);emit('silver_revalidated' if origin else 'silver_committed',kind=kind,month=month,rows=record['rows'],feed_counts=counts)
            if not a.pilot:budget.committed(label)
            return record
        # Assemble new working references; every adopted field retains its original computation lineage.
        adopted=get(a.storage_catalog+'/adopted_core_outputs.json')
        if adopted['source_code_sha256']!=original_contract['code_sha256']:raise ValueError('Adopted core stage lineage differs')
        def adopt(label,record,lineage):
            result=dict(record);result['contract_sha256']=digest(contract);result['adopted_from']=lineage
            receipt=root+'/commits/'+label+'.json'
            if exists(receipt):
                if get(receipt)!=result:raise ValueError('Adopted receipt changed: '+label)
            else:
                for part in record['files']:
                    if files.fs(part['path']).getFileStatus(files.path(part['path'])).getLen()!=part['bytes']:raise ValueError('Adopted output file changed')
                put(receipt,result)
            return result
        for (kind,month),items in sorted(groups.items()):
            if kind!='core':continue
            record=get(a.storage_catalog+'/core/'+month+'.json')
            if record['contract_sha256']!=digest(catalog) or record['rows']!=sum(item['rows'] for item in items) or record['month']!=month or record['kind']!='core':raise ValueError('Compressed core identity/count mismatch')
            proof=get(a.storage_catalog+'/proofs/'+month+'.json')
            if proof['status']!='FULL_MONTH_COMPACTION_INDEPENDENTLY_VERIFIED' or proof['rows']!=record['rows'] or proof['original_per_file_content_digests']!='all_match':raise ValueError('Compressed core verification missing')
            result=adopt('silver-core-'+month,record,dict(catalog=a.storage_catalog,record_sha256=digest(record),proof_sha256=digest(proof)))
            accepted_receipts['core'].append(result)
        core_records=adopted['records']
        feature_receipts=[adopt(name,core_records[name],dict(source_code_sha256=adopted['source_code_sha256'],record_sha256=digest(core_records[name]))) for name in sorted(core_records) if name.startswith('features-')]
        def stage_record(name):return adopt(name,core_records[name],dict(source_code_sha256=adopted['source_code_sha256'],record_sha256=digest(core_records[name])))
        core_record=stage_record('core-baselines');p_record=stage_record('persistence-baselines')
        raw_record=stage_record('raw-scores');score_record=stage_record('risk-scores');diagnostic_record=stage_record('warmup-coverage')
        scores=spark.read.parquet(score_record['uri'])
        # Optional GKG remains coverage-only while the approved dictionary is empty.
        gkg_coverage=[]
        for (kind,month),items in sorted(groups.items()):
            if kind!='gkg':continue
            result=parse_group(kind,month,items);accepted_receipts[kind].append(result)
        gkg_months=sorted({re.search(r'/available_month=([0-9-]+)/',f['path']).group(1) for r in accepted_receipts['gkg'] for f in r['files']})
        for month in gkg_months:
            if not '2023-08'<=month<='2024-04':continue
            receipt=root+'/commits/gkg-coverage-'+month+'.json'
            if exists(receipt):gkg_coverage.append(get(receipt));continue
            data=read_typed(accepted_receipts['gkg'],month).where("accepted AND feed='gkg'").withColumn('feature_day',F.to_date('available_at'))
            chosen=reference._latest(data,['document_id','feature_day'],['available_at','record_id','observation_id'])
            assoc=chosen.select('document_id','observation_id','record_id','feature_day',F.explode('gkg_assignments').alias('_r')).select('*','_r.*').drop('_r')
            assoc=assoc.withColumn('approved_theme_match',F.lit(None).cast('boolean')).withColumn('theme_status',F.lit('pending_dictionary_approval'))
            restored,ar=save('gkg-associations-'+month,assoc)
            region=restored.groupBy('region_kind','region_id','feature_day').agg(F.countDistinct('document_id').alias('region_article_count'))
            region=region.withColumn('theme_evaluable_count',F.lit(0)).withColumn('gkg_raw',F.lit(None).cast('double'))
            _,cr=save('gkg-coverage-'+month,region)
            record=dict(associations=ar,coverage=cr);put(receipt,record);gkg_coverage.append(record);emit('gkg_coverage_committed',month=month,associations=ar['rows'])
            if not a.pilot:budget.committed('gkg-coverage-'+month)
        result=dict(status='HISTORICAL_PILOT_COMPLETE' if a.pilot else 'HISTORICAL_PRIVATE_REFERENCE_COMPLETE',application_id=spark.sparkContext.applicationId,
            root=root,source=a.source,contract_sha256=digest(contract),code_sha256=a.code_sha256,pilot=a.pilot,source_release_count=len(plan['inputs']),
            source_rows=sum(r['rows'] for r in plan['inputs']),storage_catalog=a.storage_catalog,core_computation_code_sha256=original_contract['code_sha256'],silver_storage_codec='ZSTD',new_output_zstd_level=9,core_silver=accepted_receipts['core'],gkg_silver=accepted_receipts['gkg'],features=feature_receipts,
            core_baselines=core_record,persistence_baselines=p_record,risk_scores=score_record,warmup_coverage=diagnostic_record,gkg_coverage=gkg_coverage,
            numeric_scores=[r.asDict() for r in scores.groupBy('variant').agg(F.count('*').alias('rows'),F.count('score').alias('numeric_scores'),F.count('threshold').alias('numeric_thresholds')).collect()],
            methodology_status='draft_not_frozen',alerts_enabled=False,source_clock='provider/source timestamp proxy',publication_time=datetime.now(timezone.utc).isoformat(),
            limitations=['Retrospective source-clock reconstruction, not proven historical first observation/publication','Known source gaps and parser rejects remain missing/ineligible',
                'Methodology and peer review pending; no formal evaluation or alert publication','GKG theme signal disabled; coverage only'],runtime_seconds=time.monotonic()-started)
        put(root+'/release.json',result);put(root+'/_SUCCESS',dict(release_sha256=digest(result)));emit('complete',status=result['status'],rows=result['source_rows'],root=root)
    except BatchYield as pause:
        emit('batch_yield',after_commit=pause.label,new_commits=budget.count,root=root,status='BATCH_CHECKPOINTED_NOT_COMPLETE')
    finally:spark.stop()


if __name__=='__main__':main()
