"""Fresh-process read gate for a completed private historical candidate."""
import argparse
import json
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from pyspark.sql import SparkSession,functions as F
from grr.transform.as_of import digest
from run_stream_bridge import Files
from grr.transform.derived_gkg_json import decode,mismatch,resource_fingerprint,ENCODING


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('root');p.add_argument('--report',type=Path,required=True);p.add_argument('--project',type=Path,default=ROOT);p.add_argument('--worker-project',default='grrproject');a=p.parse_args()
    spark=SparkSession.builder.appName('grr-historical-independent-consumer').getOrCreate();spark.sparkContext.setLogLevel('WARN');files=Files(spark)
    try:
        release=files.json(a.root+'/release.json');marker=files.json(a.root+'/_SUCCESS')
        if marker!={'release_sha256':digest(release)}:raise ValueError('Uncommitted or changed producer release')
        if release['contract_sha256']!=digest(files.json(a.root+'/contract.json')):raise ValueError('Historical contract changed')
        if release['alerts_enabled'] or release['methodology_status']!='draft_not_frozen':raise ValueError('Unexpected release/alert status')
        all_silver=release['core_silver']+release['gkg_silver'];silver=[]
        for record in all_silver:
            for part in record['files']:
                if files.fs(part['path']).getFileStatus(files.path(part['path'])).getLen()!=part['bytes']:raise ValueError('Silver file size changed')
            df=spark.read.parquet(record['uri'])
            if record.get('storage_encoding')==ENCODING:
                if record['kind']!='gkg' or resource_fingerprint(a.project)!=record['encoding_resource_fingerprint']:raise ValueError('GKG decoder version differs')
                logical_columns=[field['name'] for field in record['schema']['fields']]
                df=decode(df,logical_columns,a.worker_project,keep_hash=True,expected_fingerprint=record['encoding_resource_fingerprint'])
                if df.where(mismatch(df)).limit(1).count():raise ValueError('Persisted GKG reconstructed JSON hash differs')
                df=df.select(*logical_columns)
            expected_types={field['name']:field['type'] for field in record['schema']['fields']}
            if {field.name:field.dataType.jsonValue() for field in df.schema.fields}!=expected_types:raise ValueError('Logical Silver types differ')
            rows=[r.asDict() for r in df.groupBy('source_day').agg(F.count('*').alias('rows'),F.sum(F.when(~F.col('accepted'),1).otherwise(0)).alias('rejected')).collect()]
            expected={r['source_day']:(r['rows'],r['rejected']) for r in record['reconciliation']}
            if {r['source_day']:(r['rows'],r['rejected']) for r in rows}!=expected:raise ValueError('Independent Silver daily reconciliation mismatch')
            silver.append(dict(kind=record['kind'],month=record['month'],rows=sum(r['rows'] for r in rows),rejected=sum(r['rejected'] for r in rows)))
        if sum(r['rows'] for r in silver)!=release['source_rows']:raise ValueError('Total historical source count mismatch')
        tables={}
        for name in ('core_baselines','persistence_baselines','risk_scores','warmup_coverage'):
            record=release[name];df=spark.read.parquet(record['uri']);n=df.count()
            if n!=record['rows']:raise ValueError('Persisted table count mismatch: '+name)
            tables[name]=n
        # Verify the remaining persisted outputs as well as the core tables above.
        ancillary=[]
        for category,records in [('features',release['features'])]+[('gkg_associations',[item['associations'] for item in release['gkg_coverage']]),('gkg_coverage',[item['coverage'] for item in release['gkg_coverage']])]:
            for record in records:
                for part in record['files']:
                    if files.fs(part['path']).getFileStatus(files.path(part['path'])).getLen()!=part['bytes']:raise ValueError('Ancillary file size changed')
                frame=spark.read.parquet(record['uri']);n=frame.count()
                if n!=record['rows']:raise ValueError('Ancillary persisted row count mismatch')
                if frame.where("alerts_enabled OR methodology_status<>'draft_not_frozen'").limit(1).count():raise ValueError('Unexpected ancillary publication status')
                if category=='gkg_associations':
                    if frame.where("approved_theme_match IS NOT NULL OR theme_status<>'pending_dictionary_approval'").limit(1).count():raise ValueError('Unapproved GKG theme result')
                    keys=['document_id','feature_day','region_kind','region_id']
                    if frame.groupBy(*keys).count().where('count<>1').limit(1).count():raise ValueError('Duplicate GKG article-region/day association')
                elif category=='gkg_coverage':
                    if frame.where('gkg_raw IS NOT NULL OR theme_evaluable_count<>0').limit(1).count():raise ValueError('Unexpected real GKG signal')
                    if frame.groupBy('region_kind','region_id','feature_day').count().where('count<>1').limit(1).count():raise ValueError('Duplicate GKG coverage key')
                ancillary.append(dict(category=category,uri=record['uri'],rows=n))
        scores=spark.read.parquet(release['risk_scores']['uri'])
        if scores.where('alerts_enabled OR isnan(score) OR score<0 OR score>100').limit(1).count():raise ValueError('Invalid score or alert')
        if scores.where("variant='gkg' AND score IS NOT NULL").limit(1).count():raise ValueError('Unapproved real GKG score')
        if scores.where('threshold IS NOT NULL AND threshold_valid_days<300').limit(1).count():raise ValueError('Threshold warm-up bypass')
        if scores.groupBy('region_kind','region_id','feature_day','variant').count().where('count<>1').limit(1).count():raise ValueError('Duplicate score key')
        result=dict(status='HISTORICAL_INDEPENDENT_CONSUMER_OK',root=a.root,release_sha256=digest(release),application_id=spark.sparkContext.applicationId,
            source_rows=release['source_rows'],source_releases=release['source_release_count'],silver=silver,tables=tables,ancillary=ancillary,
            numeric_scores=[r.asDict() for r in scores.groupBy('variant').agg(F.count('*').alias('rows'),F.count('score').alias('numeric_scores'),F.count('threshold').alias('numeric_thresholds')).collect()],
            pilot=release['pilot'],alerts_enabled=False,methodology_status='draft_not_frozen')
        files.write(a.root+'/consumer_checks/'+spark.sparkContext.applicationId+'.json',result)
        if not files.exists(a.root+'/_VERIFIED'):
            files.write(a.root+'/consumer_verified.json',result);files.write(a.root+'/_VERIFIED',dict(release_sha256=digest(release),consumer_sha256=digest(result)))
        elif files.json(a.root+'/_VERIFIED')['release_sha256']!=digest(release):raise ValueError('Verified pointer names another release')
        a.report.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8');print('GRR_HISTORY_CONSUMER_OK '+json.dumps(result),flush=True)
    finally:spark.stop()


if __name__=='__main__':main()
