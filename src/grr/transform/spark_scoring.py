"""B09 native Spark transforms. No driver collection or Python UDFs.

Input geography is the version-keyed B03 dimension; this module does not infer H3
from broad centroids. Reference loaders and bounded comparisons live in scripts.
"""
from pyspark.sql import functions as F,Window

KEYS=['region_kind','region_id']
SUPPORT=['event_count','document_count','severity_event_count','severity_document_count','tone_document_count','gkg_article_count']


def _reasons(*columns):
    return F.filter(F.array(*columns),lambda x:x.isNotNull())


def _latest(data,partition,ordering):
    return data.withColumn('_rank',F.row_number().over(Window.partitionBy(*partition).orderBy(*[F.col(name).desc() for name in ordering]))).where('_rank=1').drop('_rank')


def daily_features(events,mentions,assignments,*,start,end,cutoff,complete=False,data_mode='real'):
    events=events.dropDuplicates(['observation_id']).where(F.col('available_at')<=F.to_timestamp(F.lit(cutoff)))
    events=_latest(events,['event_key'],['available_at','record_id','observation_id']).where((F.col('available_at')>=F.to_timestamp(F.lit(start)))&(F.col('available_at')<F.to_timestamp(F.lit(end))))
    events=events.select('event_key','observation_id','record_id','available_at','goldstein','quad_class','event_occurrence_day').withColumn('feature_day',F.to_date('available_at'))
    mentions=mentions.dropDuplicates(['observation_id']).where((F.col('available_at')<=F.to_timestamp(F.lit(cutoff)))&(F.col('available_at')>=F.to_timestamp(F.lit(start)))&(F.col('available_at')<F.to_timestamp(F.lit(end))))
    mentions=mentions.select('event_key','document_id','tone',F.col('available_at').alias('mention_available_at'),F.col('record_id').alias('mention_record_id'),F.col('observation_id').alias('mention_observation_id'))
    matched=mentions.join(events.select('event_key','feature_day'),'event_key').where(F.to_date('mention_available_at')==F.col('feature_day')).drop('feature_day')
    docs=_latest(matched,['event_key','document_id'],['mention_available_at','mention_record_id','mention_observation_id'])
    weights=docs.groupBy('event_key').agg(F.count('*').alias('m'))
    members=events.join(assignments.select('observation_id',*KEYS).distinct(),'observation_id').join(weights,'event_key','left').fillna({'m':0})
    grain=KEYS+['feature_day']
    stats=members.groupBy(*grain).agg(F.count('*').alias('event_count'),
        F.sum(F.when(F.col('quad_class').isin(3,4),1).otherwise(0)).alias('conflict_event_count'),
        F.sum(F.when(F.col('quad_class').isNull(),1).otherwise(0)).alias('invalid_quad_class_count'),
        F.sum(F.when(F.col('goldstein').isNull(),1).otherwise(0)).alias('invalid_goldstein_event_count'),
        F.sum(F.when(F.col('m')==0,1).otherwise(0)).alias('events_without_documents'),F.sum('m').alias('event_document_count'),
        F.sum(F.when(F.col('goldstein').isNotNull()&(F.col('m')>0),1).otherwise(0)).alias('severity_event_count'),
        F.sum(F.when(F.col('goldstein').isNotNull(),-F.col('goldstein')*F.col('m')).otherwise(0.0)).alias('severity_numerator'),
        F.sum(F.when(F.col('goldstein').isNotNull(),F.col('m')).otherwise(0)).alias('severity_denominator'),
        F.max('available_at').alias('_event_latest'),F.sort_array(F.collect_set('observation_id')).alias('_event_ids'))
    regional=members.select(*grain,'event_key','goldstein').join(docs,'event_key')
    severity_docs=regional.groupBy(*grain).agg(F.countDistinct(F.when(F.col('goldstein').isNotNull(),F.col('document_id'))).alias('severity_document_count'))
    tones=_latest(regional,grain+['document_id'],['mention_available_at','mention_record_id','mention_observation_id'])
    tone_stats=tones.groupBy(*grain).agg(F.count('*').alias('document_count'),F.count('tone').alias('tone_document_count'),
        F.sum(F.coalesce('tone',F.lit(0.0))).alias('tone_sum'),F.max('mention_available_at').alias('_mention_latest'))
    mention_stats=members.select(*grain,'event_key').join(matched,'event_key').groupBy(*grain).agg(
        F.count('*').alias('matched_mention_count'),F.sort_array(F.collect_set('mention_observation_id')).alias('_mention_ids'))
    out=stats.join(tone_stats,grain,'left').join(severity_docs,grain,'left').join(mention_stats,grain,'left').fillna({
        'document_count':0,'tone_document_count':0,'tone_sum':0.0,'severity_document_count':0,'matched_mention_count':0})
    out=out.withColumn('volume_raw',F.col('conflict_event_count')/F.col('event_count')).withColumn('severity_raw',F.when(F.col('severity_denominator')>0,F.col('severity_numerator')/F.col('severity_denominator'))).withColumn('tone_raw',F.when(F.col('tone_document_count')>0,-F.col('tone_sum')/F.col('tone_document_count')))
    out=out.withColumn('tone_missing_document_count',F.col('document_count')-F.col('tone_document_count')).withColumn('known',F.to_timestamp(F.lit(cutoff))).withColumn('day',F.datediff('feature_day',F.lit('1970-01-01')))
    out=out.withColumn('data_complete',F.lit(complete)&(F.col('known')>=F.to_timestamp(F.date_add('feature_day',1))-F.expr('INTERVAL 1 MICROSECOND')))
    out=out.withColumn('latest_input_available_at',F.greatest('_event_latest','_mention_latest'))
    out=out.withColumn('feature_id',F.sha2(F.to_json(F.struct(*KEYS,'feature_day','known','_event_ids','_mention_ids')),256)).withColumn('observation_id',F.sha2(F.concat(F.lit('grr.spark.daily.v1:'),F.col('feature_id')),256))
    out=out.withColumn('gkg_raw',F.lit(None).cast('double')).withColumn('gkg_article_count',F.lit(None).cast('long')).withColumn('gkg_enabled',F.lit(False))
    return out.withColumn('data_mode',F.lit(data_mode)).drop('_event_latest','_mention_latest','_event_ids','_mention_ids')


def gkg_coverage(associations):
    # B05's selected article/region pairs are a separate, pinned producer boundary.
    data=associations.dropDuplicates(['document_id','region_kind','region_id','feature_day'])
    return data.groupBy(*KEYS,'feature_day').agg(F.countDistinct('document_id').alias('region_article_count'),
        F.count('approved_theme_match').alias('theme_evaluable_count'),
        F.sum(F.when(F.col('approved_theme_match'),1).otherwise(0)).alias('_matches')).withColumn(
            'gkg_raw',F.when(F.col('theme_evaluable_count')>0,F.col('_matches')/F.col('theme_evaluable_count'))).drop('_matches')


def core_components(features):
    events=F.when(F.col('region_kind')=='country',20).otherwise(5)
    documents=F.when(F.col('region_kind')=='country',10).otherwise(3)
    parts=[]
    for component,field,ev,doc in [('V','volume_raw','event_count','document_count'),('S','severity_raw','severity_event_count','severity_document_count'),('T','tone_raw','event_count','tone_document_count')]:
        reasons=_reasons(F.when(~F.col('data_complete'),'incomplete_day_coverage'),
            F.when(F.col(ev)<events,'insufficient_component_events'),F.when(F.col(doc)<documents,'insufficient_component_documents'),F.when(F.col(field).isNull(),'missing_raw_feature'))
        parts.append(F.struct(F.lit(component).alias('component'),F.col(field).cast('double').alias('current_raw'),reasons.alias('support_reasons')))
    reasons=F.when(~F.col('gkg_enabled'),_reasons(F.when(~F.col('data_complete'),'incomplete_day_coverage'),F.lit('gkg_disabled_pending_theme_freeze'))).otherwise(
        _reasons(F.when(~F.col('data_complete'),'incomplete_day_coverage'),F.when(F.col('gkg_article_count')<3,'insufficient_gkg_articles'),F.when(F.col('gkg_raw').isNull(),'missing_raw_feature')))
    parts.append(F.struct(F.lit('G').alias('component'),F.col('gkg_raw').cast('double').alias('current_raw'),reasons.alias('support_reasons')))
    return features.select('*',F.explode(F.array(*parts)).alias('_component')).select('*','_component.*').drop('_component').withColumn('eligible_value',F.when(F.size('support_reasons')==0,F.col('current_raw')))


def calendar_baselines(components):
    t=components.alias('t');h=components.alias('h')
    condition=(F.col('t.region_kind')==F.col('h.region_kind'))&(F.col('t.region_id')==F.col('h.region_id'))&(F.col('t.component')==F.col('h.component'))&(F.col('h.day')>=F.col('t.day')-90)&(F.col('h.day')<F.col('t.day'))&(F.col('h.known')<=F.col('t.known'))
    pairs=t.join(h,condition,'left').select(F.col('t.observation_id').alias('_target'),F.col('t.component').alias('_component'),
        F.col('h.observation_id').alias('_history_id'),F.col('h.feature_id').alias('_history_feature'),F.col('h.known').alias('_history_known'),
        F.col('h.day').alias('_history_day'),F.col('h.feature_day').alias('_history_date'),F.col('h.eligible_value').alias('_value'))
    pairs=_latest(pairs,['_target','_component','_history_day'],['_history_known','_history_feature','_history_id'])
    stats=pairs.groupBy('_target','_component').agg(F.count('_history_id').alias('observed_history_days'),F.count('_value').alias('valid_days'),
        F.avg('_value').alias('mean'),F.stddev_samp('_value').alias('sample_sd'),F.min('_value').alias('_minimum'),F.max('_value').alias('_maximum'),
        F.sort_array(F.collect_list(F.when(F.col('_value').isNotNull(),F.struct(F.col('_history_date').alias('day'),F.col('_history_id').alias('id'))))).alias('_valid_history'))
    # Distributed partial aggregates can leave rounding noise even when every
    # eligible input is exactly the same float. Detect that exact condition;
    # do not use a variance epsilon that would erase genuinely varying history.
    stats=stats.withColumn('mean',F.when(F.col('_minimum')==F.col('_maximum'),F.col('_minimum')).otherwise(F.col('mean')))
    stats=stats.withColumn('sample_sd',F.when((F.col('valid_days')>=2)&(F.col('_minimum')==F.col('_maximum')),F.lit(0.0)).otherwise(F.col('sample_sd'))).drop('_minimum','_maximum')
    stats=stats.withColumnRenamed('_target','observation_id').withColumnRenamed('_component','component')
    out=components.join(stats,['observation_id','component'],'left').withColumn('missing_calendar_days',90-F.col('observed_history_days')).withColumn('ineligible_history_days',F.col('observed_history_days')-F.col('valid_days'))
    out=out.withColumn('current_support_eligible',F.col('eligible_value').isNotNull())
    enough=(F.col('eligible_value').isNotNull())&(F.col('valid_days')>=60)
    equal=F.abs(F.col('eligible_value')-F.col('mean'))<=F.lit(1e-12)
    out=out.withColumn('z_value',F.when(enough,F.when(F.col('sample_sd')==0,F.when(equal,F.lit(0.0))).otherwise((F.col('eligible_value')-F.col('mean'))/F.col('sample_sd'))))
    out=out.withColumn('quality_reasons',F.array_sort(F.array_distinct(F.concat('support_reasons',_reasons(F.lit('methodology_not_frozen'),
        F.when(F.col('eligible_value').isNull(),'current_ineligible_or_missing'),F.when(F.col('valid_days')<60,'insufficient_history'),
        F.when(enough&(F.col('sample_sd')==0)&~equal,'zero_variance_new_value'))))))
    return out.withColumn('valid_history_days',F.transform('_valid_history',lambda x:x['day'])).drop('_valid_history')


def persistence_components(features,volume_baselines):
    t=features.alias('t');h=volume_baselines.where("component='V'").alias('h')
    condition=(F.col('t.region_kind')==F.col('h.region_kind'))&(F.col('t.region_id')==F.col('h.region_id'))&(F.col('h.day')>=F.col('t.day')-6)&(F.col('h.day')<=F.col('t.day'))&(F.col('h.known')<=F.col('t.known'))
    pairs=t.join(h,condition,'left').select(F.col('t.observation_id').alias('_target'),F.col('h.observation_id').alias('_history_id'),
        F.col('h.feature_id').alias('_history_feature'),F.col('h.known').alias('_history_known'),F.col('h.day').alias('_history_day'),F.col('h.z_value').alias('_z'))
    pairs=_latest(pairs,['_target','_history_day'],['_history_known','_history_feature','_history_id'])
    stats=pairs.groupBy('_target').agg(F.count('_z').alias('_n'),F.sum(F.when(F.col('_z')>2,1).otherwise(0)).alias('_raw')).withColumnRenamed('_target','observation_id')
    out=features.join(stats,'observation_id').withColumn('component',F.lit('P')).withColumn('current_raw',F.when(F.col('_n')==7,F.col('_raw').cast('double')))
    out=out.withColumn('support_reasons',_reasons(F.when(F.col('current_raw').isNull(),'persistence_requires_seven_valid_volume_days')))
    return out.withColumn('eligible_value',F.col('current_raw')).drop('_n','_raw')


def risk_values(baselines,policy):
    group=KEYS+['feature_day','day','known','feature_id','observation_id','data_mode']+SUPPORT
    data=baselines.groupBy(*group).agg(F.map_from_entries(F.collect_list(F.struct('component','z_value'))).alias('_z'),
        F.map_from_entries(F.collect_list(F.struct('component','quality_reasons'))).alias('_reasons'))
    data=data.withColumn('variant',F.explode(F.array(F.lit('core'),F.lit('gkg'))))
    data=data.withColumn('model_version',F.when(F.col('variant')=='core',F.lit(policy['model_versions']['core'])).otherwise(F.lit(policy['model_versions']['gkg'])))
    data=data.withColumn('required_components',F.when(F.col('variant')=='core',F.array(*[F.lit(c) for c in 'VSTP'])).otherwise(F.array(*[F.lit(c) for c in 'VSTPG'])))
    data=data.withColumn('_z',F.transform_values('_z',lambda k,v:F.when((k==F.lit('G'))&(F.col('data_mode')!='fixture'),F.lit(None).cast('double')).otherwise(v)))
    data=data.withColumn('_values',F.transform('required_components',lambda x:F.element_at('_z',x)))
    data=data.withColumn('component_mask',F.concat_ws('',F.transform('_values',lambda x:F.when(x.isNotNull(),'1').otherwise('0'))))
    data=data.withColumn('missing_components',F.filter('required_components',lambda x:F.element_at('_z',x).isNull()))
    data=data.withColumn('contributions',F.transform('_values',lambda x:x/F.size('required_components')))
    data=data.withColumn('u',F.when(F.size('missing_components')==0,F.aggregate('contributions',F.lit(0.0),lambda total,x:total+x)))
    data=data.withColumn('score',F.when(F.col('u')>=0,100/(1+F.exp(-F.col('u')))).otherwise(100*F.exp('u')/(1+F.exp('u'))))
    data=data.withColumn('alerts_enabled',F.lit(False)).withColumn('score_status',F.when(F.col('score').isNotNull(),'reference_available').otherwise('missing_required_components'))
    data=data.withColumn('quality_reasons',F.expr("""sort_array(array_distinct(concat(array('methodology_not_frozen'),
      flatten(transform(required_components,c -> CASE WHEN element_at(_z,c) IS NULL THEN
        concat(array(concat('missing_required_component:',c)),
          transform(filter(coalesce(element_at(_reasons,c),array('missing_component_baseline')),q -> q <> 'methodology_not_frozen'),q -> concat('component:',c,':',q)))
        ELSE cast(array() AS array<string>) END)),
      CASE WHEN variant='gkg' AND data_mode <> 'fixture' THEN array('gkg_disabled_pending_theme_freeze') ELSE cast(array() AS array<string>) END)))"""))
    return data.drop('_values')


def daily_thresholds(scores):
    t=scores.alias('t');h=scores.alias('h')
    condition=(F.col('t.region_kind')==F.col('h.region_kind'))&(F.col('t.region_id')==F.col('h.region_id'))&(F.col('t.variant')==F.col('h.variant'))&(F.col('t.model_version')==F.col('h.model_version'))&(F.col('h.day')>=F.col('t.day')-365)&(F.col('h.day')<F.col('t.day'))&(F.col('h.known')<=F.col('t.known'))
    pairs=t.join(h,condition,'left').select(F.col('t.observation_id').alias('_target'),F.col('t.variant').alias('_variant'),F.col('h.observation_id').alias('_history_id'),
        F.col('h.feature_id').alias('_history_feature'),F.col('h.known').alias('_history_known'),F.col('h.day').alias('_history_day'),F.col('h.score').alias('_score'))
    pairs=_latest(pairs,['_target','_variant','_history_day'],['_history_known','_history_feature','_history_id'])
    stats=pairs.groupBy('_target','_variant').agg(F.count('_history_id').alias('threshold_observed_days'),F.count('_score').alias('threshold_valid_days'),
        F.sort_array(F.collect_list('_score')).alias('_sorted_scores')).withColumnRenamed('_target','observation_id').withColumnRenamed('_variant','variant')
    out=scores.join(stats,['observation_id','variant']).withColumn('threshold_missing_calendar_days',365-F.col('threshold_observed_days')).withColumn('threshold_ineligible_days',F.col('threshold_observed_days')-F.col('threshold_valid_days'))
    out=out.withColumn('threshold_order_statistic_rank',F.when(F.col('threshold_valid_days')>0,F.floor((98*F.col('threshold_valid_days')+99)/100).cast('int')))
    out=out.withColumn('threshold',F.when(F.col('threshold_valid_days')>=300,F.expr('element_at(_sorted_scores, threshold_order_statistic_rank)')))
    out=out.withColumn('threshold_status',F.when(F.col('threshold').isNotNull(),'reference_available').otherwise('insufficient_threshold_history'))
    out=out.withColumn('quality_reasons',F.array_sort(F.array_distinct(F.concat('quality_reasons',_reasons(F.when(F.col('threshold_valid_days')<300,'insufficient_threshold_history'))))))
    return out.withColumn('reference_crossing',F.when(F.col('score').isNotNull()&F.col('threshold').isNotNull(),F.col('score')>F.col('threshold'))).drop('_sorted_scores')
