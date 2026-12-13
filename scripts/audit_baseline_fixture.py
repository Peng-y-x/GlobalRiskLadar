"""Independent NumPy calendar audit for the single-version B07 synthetic fixture."""
from collections import defaultdict
from datetime import date,timedelta
import json
import math
from pathlib import Path
import argparse
import numpy as np


def audit(packet):
    source=[json.loads(line) for line in (packet/'source.jsonl').read_text().splitlines()]
    if any(r['feature']['data_mode']!='fixture' for r in source):raise ValueError('Audit is synthetic-only')
    policy=json.loads((packet/'policy.json').read_text());snapshot=json.loads((packet/'snapshot.json').read_text())
    grouped=defaultdict(dict)
    for row in source:
        f=row['feature'];key=f['region_kind'],f['region_id'];day=date.fromisoformat(f['feature_day'])
        if day in grouped[key]:raise ValueError('Audit requires one feature version per region/day')
        grouped[key][day]=row
    expected={}
    for region,days in grouped.items():
        raw={component:{} for component in ('V','S','T','P','G')};z={component:{} for component in raw}
        support=policy['support'][region[0]]
        for day,row in sorted(days.items()):
            f=row['feature'];complete=f['data_complete']
            raw['V'][day]=f['volume_raw'] if complete and f['event_count']>=support['events'] and f['document_count']>=support['documents'] else None
            raw['S'][day]=f['severity_raw'] if complete and f['severity_event_count']>=support['events'] and row['severity_document_count']>=support['documents'] else None
            raw['T'][day]=f['tone_raw'] if complete and f['event_count']>=support['events'] and f['tone_document_count']>=support['documents'] else None
            g=row['gkg'];raw['G'][day]=g['raw'] if complete and g and g['article_count']>=3 else None
            for component in ('V','S','T','G','P'):
                if component=='P':
                    recent=[z['V'].get(day-timedelta(days=i)) for i in range(6,-1,-1)]
                    raw['P'][day]=sum(value>2 for value in recent) if all(value is not None for value in recent) else None
                prior=[value for observed,value in raw[component].items() if day-timedelta(days=90)<=observed<day and value is not None]
                array=np.array(prior,dtype=np.float64);n=len(prior)
                mean=float(np.mean(array)) if n else None
                sd=(0.0 if np.all(array==array[0]) else float(np.std(array,ddof=1))) if n>=2 else None
                current=raw[component].get(day);value=None
                if n>=60 and current is not None:
                    if sd==0:value=0.0 if abs(current-mean)<=1e-12 else None
                    else:value=(current-mean)/sd
                z[component][day]=value
                expected[(region[0],region[1],day.isoformat(),component)]=dict(valid_days=n,mean=mean,sample_sd=sd,z_value=value,current_raw=current)
    max_error=0;tested=0
    for row in snapshot['baselines']:
        key=row['region_kind'],row['region_id'],row['feature_day'],row['component'];other=expected[key]
        if row['valid_days']!=other['valid_days']:raise ValueError('Independent valid-day count mismatch')
        for field in ('mean','sample_sd','z_value','current_raw'):
            x,y=row[field],other[field]
            if x is None or y is None:
                if x is not y:raise ValueError('Independent null mismatch: '+str(key)+' '+field)
            else:
                if not math.isclose(x,y,abs_tol=1e-9,rel_tol=1e-9):raise ValueError('Independent numeric mismatch: '+str(key)+' '+field)
                max_error=max(max_error,abs(x-y))
        tested+=1
    return dict(status='B07_INDEPENDENT_NUMPY_AUDIT_OK',data_mode='fixture',baseline_rows=tested,numpy_version=np.__version__,
        exact_valid_day_counts=True,nulls_match=True,maximum_numeric_absolute_error=max_error,absolute_tolerance=1e-9,relative_tolerance=1e-9,
        scope='single-version synthetic aggregates; version/knowledge behavior checked by unit tests')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('packet',type=Path)
    print(json.dumps(audit(parser.parse_args().packet),sort_keys=True))
