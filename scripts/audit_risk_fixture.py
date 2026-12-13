"""Independent high-precision Decimal audit of B08 single-version golden fixtures."""
from collections import defaultdict
from datetime import date,timedelta
from decimal import Decimal,localcontext,ROUND_CEILING
import argparse
import json
import math
from pathlib import Path


def audit(packet):
    source=[json.loads(line) for line in (packet/'source.jsonl').read_text().splitlines()]
    snapshot=json.loads((packet/'snapshot.json').read_text())
    if any(row['baseline']['data_mode']!='fixture' for row in source):raise ValueError('Golden audit is fixture-only')
    groups=defaultdict(dict)
    for item in source:
        row=item['baseline'];key=row['region_kind'],row['region_id'],row['feature_day']
        if row['component'] in groups[key]:raise ValueError('Audit requires one component version per region/day')
        groups[key][row['component']]=row
    candidates={};max_error=0
    with localcontext() as ctx:
        ctx.prec=60
        for key,components in groups.items():
            for variant,required in [('core','VSTP'),('gkg','VSTPG')]:
                values=[components.get(c,{}).get('z_value') for c in required]
                contributions=[Decimal(str(v))/len(required) if v is not None else None for v in values]
                u=sum(contributions,Decimal(0)) if all(v is not None for v in values) else None
                score=Decimal(100)/(1+(-u).exp()) if u is not None else None
                known=max(row['as_of_cutoff'] for row in components.values())
                candidates[(*key,variant)]=dict(u=u,score=score,drivers=contributions,known=known)
        for row in snapshot['scores']:
            key=row['region_kind'],row['region_id'],row['feature_day'],row['variant'];other=candidates[key]
            d=date.fromisoformat(row['feature_day']);history=[]
            for (kind,region,day,variant),value in candidates.items():
                if (kind,region,variant)!=(key[0],key[1],key[3]):continue
                if d-timedelta(days=365)<=date.fromisoformat(day)<d and value['known']<=row['as_of_cutoff'] and value['score'] is not None:
                    history.append(value['score'])
            n=len(history);rank=int((Decimal('0.98')*n).to_integral_value(rounding=ROUND_CEILING)) if n else None
            threshold=sorted(history)[rank-1] if n>=300 else None
            if row['threshold_valid_days']!=n or row['threshold_order_statistic_rank']!=rank:raise ValueError('Independent threshold count/rank mismatch')
            for field,value in [('u',other['u']),('score',other['score']),('threshold',threshold)]:
                x=row[field]
                if x is None or value is None:
                    if not (x is None and value is None):raise ValueError('Independent null mismatch: '+field)
                else:
                    y=float(value)
                    if not math.isclose(x,y,abs_tol=1e-9,rel_tol=1e-9):raise ValueError('Independent arithmetic mismatch: '+field)
                    max_error=max(max_error,abs(x-y))
            expected_cross=other['score']>threshold if other['score'] is not None and threshold is not None else None
            if row['reference_crossing'] is not expected_cross:raise ValueError('Independent strict crossing mismatch')
            for driver,value in zip(row['drivers'],other['drivers']):
                actual=driver['contribution_to_u']
                if value is None:
                    if actual is not None:raise ValueError('Missing driver was reweighted')
                elif not math.isclose(actual,float(value),abs_tol=1e-9,rel_tol=1e-9):raise ValueError('Independent driver contribution mismatch')
    return dict(status='B08_INDEPENDENT_DECIMAL_AUDIT_OK',data_mode='fixture',score_rows=len(snapshot['scores']),decimal_precision=60,
        exact_threshold_counts_and_ranks=True,nulls_and_crossings_match=True,driver_contributions_checked=True,
        maximum_numeric_absolute_error=max_error,absolute_tolerance=1e-9,relative_tolerance=1e-9,
        scope='single-version standardized-component fixtures; version/knowledge rules covered by unit tests')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('packet',type=Path)
    print(json.dumps(audit(parser.parse_args().packet),sort_keys=True))
