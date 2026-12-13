"""Independent native-join/window parity before a historical bulk run."""
from datetime import date,datetime,timedelta,timezone
import json
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from grr.transform import historical as fast,spark_scoring as ref
from grr.transform.spark_parity import compare_rows,normalized
from run_spark_scoring_check import FEATURE_SCHEMA,BASELINE_EXACT,BASELINE_FLOAT,RISK_EXACT,RISK_FLOAT


def verify(spark,project):
    first=date(2022,1,1);rows=[]
    for region in ['GB','CA']:
        for i in range(650):
            if region=='GB' and i in (120,400):continue
            d=first+timedelta(days=i);v=(.85 if i%17==0 else .2+(i%5)/100) if region=='GB' else (.51 if i==500 else .5)
            row=dict(observation_id=f'{region}-{i}',feature_id=f'feature-{region}-{i}',data_mode='fixture',region_kind='country',region_id=region,
                feature_day=d,day=(d-date(1970,1,1)).days,known=datetime.combine(d+timedelta(days=1),datetime.min.time(),tzinfo=timezone.utc)-timedelta(microseconds=1),
                data_complete=i!=350,event_count=100,conflict_event_count=int(100*v),invalid_quad_class_count=0,invalid_goldstein_event_count=0,
                events_without_documents=0,event_document_count=50,document_count=50,matched_mention_count=50,severity_event_count=100,severity_document_count=50,
                severity_numerator=100.0,severity_denominator=50,tone_sum=-100.0,tone_document_count=50,tone_missing_document_count=0,
                volume_raw=v,severity_raw=2+(i%7)/10 if region=='GB' else 2.0,tone_raw=2+(i%11)/10 if region=='GB' else 2.0,
                latest_input_available_at=datetime.combine(d,datetime.min.time(),tzinfo=timezone.utc),gkg_raw=.1+(i%13)/100,gkg_article_count=50,gkg_enabled=True)
            rows.append(row)
    features=spark.createDataFrame(rows,FEATURE_SCHEMA).localCheckpoint(eager=True)
    policy=json.loads((Path(project)/'configs/model/risk.v1.proposed.json').read_text())
    checks={}
    def collect(frame):
        values=frame.limit(10001).collect()
        if len(values)>10000:raise ValueError('Bounded parity fixture overflow')
        return [normalized(r) for r in values]
    outputs=[]
    for name,engine in [('reference',ref),('historical_window',fast)]:
        core=engine.calendar_baselines(ref.core_components(features)).localCheckpoint(eager=True)
        p=engine.calendar_baselines(engine.persistence_components(features,core)).localCheckpoint(eager=True)
        baselines=core.unionByName(p,allowMissingColumns=True).localCheckpoint(eager=True)
        raw=ref.risk_values(baselines,policy).localCheckpoint(eager=True)
        scores=engine.daily_thresholds(raw).localCheckpoint(eager=True)
        outputs.append((baselines,scores))
    keys=['region_kind','region_id','feature_day']
    checks['baseline_and_persistence']=compare_rows(collect(outputs[0][0]),collect(outputs[1][0]),keys+['component'],BASELINE_EXACT,BASELINE_FLOAT)
    checks['risk_and_thresholds']=compare_rows(collect(outputs[0][1]),collect(outputs[1][1]),keys+['variant'],RISK_EXACT,RISK_FLOAT)
    for pair in outputs:
        for frame in pair:frame.unpersist()
    features.unpersist()
    return dict(status='HISTORICAL_NATIVE_MATH_PARITY_OK',fixture_days=650,regions=2,checks=checks,
        cases=['calendar_gaps','incomplete_day','zero_variance_equal','zero_variance_new_value','prior_only_90_and_365_days','persistence_7_days','separate_core_GKG_variants'],tolerance=1e-9)
