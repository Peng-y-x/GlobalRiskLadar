"""Distributed historical adapters; preserve source bytes by immutable pointer.

Daily selection uses a UTC day-end source cutoff, not a claim of original
historical publication. Only one selected feature version per region/day is
accepted by the calendar-window scoring path.
"""
from datetime import datetime,timezone
import json


def parse_partition(rows,project,release_id,data_mode='real'):
    from .intraday import load_resources
    from .stream_records import project_bronze
    from .gkg_regions import load_resources as load_gkg,parse_article
    from .as_of import canonical
    from .geography import normalize_event
    resources=load_resources(project);gkg=None
    for raw in rows:
        record=raw.asDict(recursive=True) if hasattr(raw,'asDict') else dict(raw)
        record.update(_change_type='insert',_commit_version=0)
        result=project_bronze(record,source_uri=record['_source_uri'],resources=resources,
            release_id=release_id,run_id=release_id,data_mode=data_mode)
        result.update(file_id=record['file_id'],line_no=record['line_no'],source_day=record['_source_day'],
            available_month=result['available_at'].strftime('%Y-%m') if result['available_at'] else record['_source_day'][:4]+'-'+record['_source_day'][4:6],
            geography_json=None,gkg_parsed_json=None,gkg_assignments=[])
        # Accepted rows retain B01's exact immutable raw pointer and payload SHA;
        # raw bytes remain in the pinned Bronze release. Keep rejected bytes.
        if result['accepted']:result['raw_payload']=None
        if result['accepted'] and record['feed']=='events':
            typed=json.loads(result['typed_json'])
            result['geography_json']=canonical(normalize_event(typed,resources[2][1],resources[2][2]))
        if result['accepted'] and record['feed']=='gkg':
            if gkg is None:gkg=load_gkg(project)
            typed=json.loads(result['typed_json'])
            parsed=parse_article(typed,result['observation_id'],gkg[2],gkg[3],gkg[4])
            regions={(r['region_kind'],r['region_id']) for place in parsed['locations']['locations'] if place['preferred_source'] for r in place['regions']}
            result.update(gkg_parsed_json=canonical(parsed),gkg_assignments=[dict(region_kind=k,region_id=r) for k,r in sorted(regions)])
        yield result


def daily_features(observations,*,start,end,complete_days):
    from pyspark.sql import functions as F
    from . import spark_scoring as ref
    data=observations.where('accepted').where((F.col('available_at')>=F.to_timestamp(F.lit(start)))&(F.col('available_at')<F.to_timestamp(F.lit(end))))
    # Namespacing only the transient analytical join key makes the existing
    # single-window transform exactly equivalent to independent day-end queries.
    data=data.withColumn('event_key',F.concat('event_key',F.lit('@'),F.date_format('available_at','yyyy-MM-dd')))
    events=data.where("feed='events'");mentions=data.where("feed='mentions'")
    assignments=events.select('observation_id',F.explode('assignments').alias('_r')).select('observation_id','_r.*')
    output=ref.daily_features(events,mentions,assignments,start=start,end=end,cutoff=end,complete=False,data_mode='real')
    output=output.withColumn('known',F.to_timestamp(F.date_add('feature_day',1))-F.expr('INTERVAL 1 MICROSECOND'))
    output=output.withColumn('feature_id',F.sha2(F.to_json(F.struct('feature_id','known')),256))
    output=output.withColumn('observation_id',F.sha2(F.concat(F.lit('grr.historical.daily.v1:'),'feature_id'),256))
    coverage=complete_days.select(F.to_date('source_day','yyyyMMdd').alias('feature_day'),'day_complete')
    return output.drop('data_complete').join(coverage,'feature_day','left').withColumn('data_complete',F.coalesce('day_complete',F.lit(False))).drop('day_complete')


def calendar_baselines(components):
    from pyspark.sql import functions as F,Window
    from .spark_scoring import _reasons
    w=Window.partitionBy('region_kind','region_id','component').orderBy('day').rangeBetween(-90,-1)
    out=components.withColumn('observed_history_days',F.count(F.lit(1)).over(w)).withColumn('valid_days',F.count('eligible_value').over(w))
    out=out.withColumn('mean',F.avg('eligible_value').over(w)).withColumn('sample_sd',F.stddev_samp('eligible_value').over(w))
    out=out.withColumn('_min',F.min('eligible_value').over(w)).withColumn('_max',F.max('eligible_value').over(w))
    out=out.withColumn('mean',F.when(F.col('_min')==F.col('_max'),F.col('_min')).otherwise(F.col('mean')))
    out=out.withColumn('sample_sd',F.when((F.col('valid_days')>=2)&(F.col('_min')==F.col('_max')),F.lit(0.0)).otherwise(F.col('sample_sd')))
    out=out.withColumn('valid_history_days',F.sort_array(F.collect_list(F.when(F.col('eligible_value').isNotNull(),F.col('feature_day'))).over(w)))
    out=out.withColumn('missing_calendar_days',90-F.col('observed_history_days')).withColumn('ineligible_history_days',F.col('observed_history_days')-F.col('valid_days'))
    out=out.withColumn('current_support_eligible',F.col('eligible_value').isNotNull())
    enough=F.col('eligible_value').isNotNull()&(F.col('valid_days')>=60);equal=F.abs(F.col('eligible_value')-F.col('mean'))<=1e-12
    out=out.withColumn('z_value',F.when(enough,F.when(F.col('sample_sd')==0,F.when(equal,F.lit(0.0))).otherwise((F.col('eligible_value')-F.col('mean'))/F.col('sample_sd'))))
    out=out.withColumn('quality_reasons',F.array_sort(F.array_distinct(F.concat('support_reasons',_reasons(F.lit('methodology_not_frozen'),
        F.when(F.col('eligible_value').isNull(),'current_ineligible_or_missing'),F.when(F.col('valid_days')<60,'insufficient_history'),
        F.when(enough&(F.col('sample_sd')==0)&~equal,'zero_variance_new_value'))))))
    return out.drop('_min','_max')


def persistence_components(features,baselines):
    from pyspark.sql import functions as F,Window
    from .spark_scoring import _reasons
    w=Window.partitionBy('region_kind','region_id').orderBy('day').rangeBetween(-6,0)
    volume=baselines.where("component='V'").withColumn('_n',F.count('z_value').over(w)).withColumn('_raw',F.sum(F.when(F.col('z_value')>2,1).otherwise(0)).over(w))
    values=volume.select('observation_id',F.when(F.col('_n')==7,F.col('_raw').cast('double')).alias('current_raw'))
    out=features.join(values,'observation_id').withColumn('component',F.lit('P'))
    return out.withColumn('support_reasons',_reasons(F.when(F.col('current_raw').isNull(),'persistence_requires_seven_valid_volume_days'))).withColumn('eligible_value',F.col('current_raw'))


def daily_thresholds(scores):
    from pyspark.sql import functions as F,Window
    from .spark_scoring import _reasons
    w=Window.partitionBy('region_kind','region_id','variant','model_version').orderBy('day').rangeBetween(-365,-1)
    out=scores.withColumn('threshold_observed_days',F.count(F.lit(1)).over(w)).withColumn('threshold_valid_days',F.count('score').over(w))
    out=out.withColumn('_sorted_scores',F.sort_array(F.collect_list('score').over(w)))
    out=out.withColumn('threshold_missing_calendar_days',365-F.col('threshold_observed_days')).withColumn('threshold_ineligible_days',F.col('threshold_observed_days')-F.col('threshold_valid_days'))
    out=out.withColumn('threshold_order_statistic_rank',F.when(F.col('threshold_valid_days')>0,F.floor((98*F.col('threshold_valid_days')+99)/100).cast('int')))
    out=out.withColumn('threshold',F.when(F.col('threshold_valid_days')>=300,F.expr('element_at(_sorted_scores, threshold_order_statistic_rank)')))
    out=out.withColumn('threshold_status',F.when(F.col('threshold').isNotNull(),'reference_available').otherwise('insufficient_threshold_history'))
    out=out.withColumn('quality_reasons',F.array_sort(F.array_distinct(F.concat('quality_reasons',_reasons(F.when(F.col('threshold_valid_days')<300,'insufficient_threshold_history'))))))
    return out.withColumn('reference_crossing',F.when(F.col('score').isNotNull()&F.col('threshold').isNotNull(),F.col('score')>F.col('threshold'))).drop('_sorted_scores')
