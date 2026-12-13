"""Native distributed rolling B10 statistics and immutable-snapshot core scores."""
from datetime import timedelta
from pyspark.sql import functions as F,Window
from .as_of import instant,utc
from .spark_scoring import _latest,KEYS

def rolling_statistics(observations,*,end,cutoff,complete=False):
    t=instant(end);a=utc(t-timedelta(days=1));end=utc(t)
    eligible=observations.where((F.col('available_at')<F.to_timestamp(F.lit(end)))&(F.col('available_at')<=F.to_timestamp(F.lit(cutoff))))
    events=_latest(eligible.where("feed='events'"),['event_key'],['available_at','record_id','observation_id']).where(F.col('available_at')>=F.to_timestamp(F.lit(a)))
    events=events.withColumn('_event_day',F.to_date('available_at'))
    mentions=eligible.where((F.col('feed')=='mentions')&(F.col('available_at')>=F.to_timestamp(F.lit(a)))).select('event_key','document_id','tone',
        F.col('available_at').alias('_mention_time'),F.col('record_id').alias('_mention_record'),F.col('observation_id').alias('_mention_id'))
    matched=mentions.join(events.select('event_key','_event_day'),'event_key').where(F.to_date('_mention_time')==F.col('_event_day')).drop('_event_day')
    docs=_latest(matched,['event_key','document_id'],['_mention_time','_mention_record','_mention_id'])
    weights=docs.groupBy('event_key').agg(F.count('*').alias('_weight'))
    members=events.withColumn('_region',F.explode('assignments')).select('*','_region.*').drop('_region')
    members=members.join(weights,'event_key','left').fillna({'_weight':0})
    stats=members.groupBy(*KEYS).agg(F.count('*').alias('event_count'),
        F.sum(F.when(F.col('quad_class').isin(3,4),1).otherwise(0)).alias('conflict_event_count'),
        F.sum(F.when(F.col('goldstein').isNotNull()&(F.col('_weight')>0),1).otherwise(0)).alias('severity_event_count'),
        F.sum(F.when(F.col('goldstein').isNotNull(),-F.col('goldstein')*F.col('_weight')).otherwise(0.0)).alias('severity_numerator'),
        F.sum(F.when(F.col('goldstein').isNotNull(),F.col('_weight')).otherwise(0)).alias('severity_denominator'),
        F.sort_array(F.collect_set('observation_id')).alias('_event_ids'))
    regional=members.select(*KEYS,'event_key','goldstein').join(docs,'event_key')
    severity_docs=regional.groupBy(*KEYS).agg(F.countDistinct(F.when(F.col('goldstein').isNotNull(),F.col('document_id'))).alias('severity_document_count'))
    tones=_latest(regional,KEYS+['document_id'],['_mention_time','_mention_record','_mention_id'])
    tone_stats=tones.groupBy(*KEYS).agg(F.count('*').alias('document_count'),F.count('tone').alias('tone_document_count'),
        F.sum(F.coalesce('tone',F.lit(0.0))).alias('tone_sum'))
    mention_ids=members.select(*KEYS,'event_key').join(matched,'event_key').groupBy(*KEYS).agg(F.sort_array(F.collect_set('_mention_id')).alias('_mention_ids'))
    out=stats.join(tone_stats,KEYS,'left').join(severity_docs,KEYS,'left').join(mention_ids,KEYS,'left').fillna({'document_count':0,'tone_document_count':0,'tone_sum':0.0,'severity_document_count':0})
    out=out.withColumn('volume_raw',F.col('conflict_event_count')/F.col('event_count')).withColumn('severity_raw',F.when(F.col('severity_denominator')>0,F.col('severity_numerator')/F.col('severity_denominator')))
    out=out.withColumn('tone_raw',F.when(F.col('tone_document_count')>0,-F.col('tone_sum')/F.col('tone_document_count')))
    out=out.withColumn('window_start',F.to_timestamp(F.lit(a))).withColumn('window_end',F.to_timestamp(F.lit(end))).withColumn('as_of_cutoff',F.to_timestamp(F.lit(cutoff)))
    out=out.withColumn('utc_slot',F.date_format('window_end','HH:mm')).withColumn('window_kind',F.lit('rolling_24h')).withColumn('data_complete',F.lit(complete))
    out=out.withColumn('feature_id',F.sha2(F.to_json(F.struct(*KEYS,'window_end','as_of_cutoff','_event_ids','_mention_ids')),256)).drop('_event_ids','_mention_ids')
    return out


def score_statistics(features,snapshots):
    t=features.alias('t');s=snapshots.alias('s')
    cond=(F.col('t.region_kind')==F.col('s.region_kind'))&(F.col('t.region_id')==F.col('s.region_id'))&(F.col('t.utc_slot')==F.col('s.utc_slot'))&(
        F.col('s.target_endpoint')<=F.col('t.window_end'))&(F.col('s.available_at')<=F.col('t.as_of_cutoff'))
    joined=t.join(s,cond,'left').select('t.*',*[F.col('s.'+name).alias('_'+name) for name in snapshots.columns if name not in KEYS+['utc_slot']])
    joined=_latest(joined,['feature_id'],['_target_endpoint','_available_at','_snapshot_id'])
    fresh=F.col('_target_endpoint')==F.col('window_end')
    out=joined.withColumn('baseline_status',F.when(F.col('_snapshot_id').isNull(),'missing').when(fresh,'fresh').otherwise('stale'))
    gates_e=F.when(F.col('region_kind')=='country',20).otherwise(5);gates_d=F.when(F.col('region_kind')=='country',10).otherwise(3)
    for c,raw,ev,doc in [('V','volume_raw','event_count','document_count'),('S','severity_raw','severity_event_count','severity_document_count'),('T','tone_raw','event_count','tone_document_count')]:
        current=F.col(raw);mean=F.col('_'+c+'_mean');sd=F.col('_'+c+'_sd')
        eligible=fresh&F.col('data_complete')&(F.col(ev)>=gates_e)&(F.col(doc)>=gates_d)&(F.col('_'+c+'_n')>=60)&current.isNotNull()
        z=F.when(sd==0,F.when(F.abs(current-mean)<=F.lit(1e-12),F.lit(0.0))).otherwise((current-mean)/sd)
        out=out.withColumn(c+'_z',F.when(eligible,z))
    out=out.withColumn('P_z',F.when(fresh,F.col('_P_z')))
    out=out.withColumn('required_components',F.array(*[F.lit(c) for c in 'VSTP'])).withColumn('contributions',F.array(*[F.col(c+'_z')/4 for c in 'VSTP']))
    out=out.withColumn('u',F.when(F.forall('contributions',lambda x:x.isNotNull()),F.aggregate('contributions',F.lit(0.0),lambda a,b:a+b)))
    out=out.withColumn('score',F.when(F.col('u')>=0,100/(1+F.exp(-F.col('u')))).otherwise(100*F.exp('u')/(1+F.exp('u'))))
    out=out.withColumn('baseline_snapshot_id',F.col('_snapshot_id')).withColumn('baseline_available_at',F.col('_available_at'))
    out=out.withColumn('persistence_day',F.to_date('_P_day')).withColumn('threshold',F.lit(None).cast('double')).withColumn('reference_crossing',F.lit(None).cast('boolean'))
    return out.withColumn('provisional',F.lit(True)).withColumn('alerts_enabled',F.lit(False)).withColumn('variant',F.lit('core')).withColumn(
        'model_version',F.lit('grr.core.rolling24h.b10.proposed')).withColumn('score_id',F.sha2(F.to_json(F.struct('feature_id','baseline_snapshot_id','as_of_cutoff')),256))
