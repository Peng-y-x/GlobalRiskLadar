"""Recompute D07 local replay counts, percentiles and rates from event timings."""
import json, math, sys, hashlib
from pathlib import Path

def check(folder):
    summary=json.loads((folder/'results.json').read_text())
    if summary['code']!=hashlib.sha256(Path(__file__).with_name('d07_replay.py').read_bytes()).hexdigest():
        raise ValueError('Runner changed')
    if [(r['requested'],r['restart']) for r in summary['runs']]!=[(250,False),(1000,False),(5000,False),(20000,False),(1000,True)]:
        raise ValueError('Unexpected campaign')
    for row in summary['runs']:
        event=json.loads((folder/(row['topic']+'.json')).read_text())
        t=event['times']
        n=len(t)
        if n!=4722 or row['records']!=n or row['numeric']!=389 or row['end_lag'] or bool(row['redeliveries'])!=row['restart']:
            raise ValueError('Bad counts')
        if any(i!=j or not s<=c<=r for j,(i,s,c,r) in enumerate(t)):
            raise ValueError('Missing or inverted timestamp')
        if event['batches'][-1]['end']!=n or event['batches'][-1]['lag']!=0:
            raise ValueError('Unfinished drain')
        for key,col,p in [('p50_ms',2,.5),('p95_ms',2,.95),('p99_ms',2,.99),('readback_p95_ms',3,.95)]:
            if sorted((x[col]-x[1])*1000 for x in t)[math.ceil(n*p)-1]!=row[key]:
                raise ValueError(key)
        if (row['offered']!=(n-1)/(t[-1][1]-t[0][1]) or row['published']!=n/(t[-1][2]-t[0][1])
            or row['outstanding_at_last_send']!=sum(x[2]>t[-1][1] for x in t)
            or row['peak_sampled_lag']!=max(b['lag'] for b in event['batches'])):
            raise ValueError('Rate or backlog mismatch')
    print('D07_TIMINGS_OK')

if __name__=='__main__':
    check(Path(sys.argv[1]))
