"""Validate a single D06 run and summarize executor scaling."""
import hashlib
import json
from pathlib import Path
import statistics
import sys


def summarize(folder):
    trials = {}
    source = hashlib.sha256((folder/'scale.py').read_bytes()).hexdigest()
    attempts = [line.split() for line in (folder/'attempts.txt').read_text().splitlines()]
    if [row[0] for row in attempts] != ['1-2','1-4','2-4'] or any(row[-1]!='0' for row in attempts):
        raise ValueError('Failed or incomplete campaign')
    for config, start, end, status in attempts:
        n,p = map(int,config.split('-'))
        events = [json.loads(line) for line in (folder/(config+'.jsonl')).read_text().splitlines()]
        setup = events[0]
        expected = {2:(73480,754545687,198262,8004),4:(151247,1551577916,406745,10383)}[p]
        if ([e['event'] for e in events] != ['setup']+['materialized','verified']*4+['complete']
                or setup['master']!='yarn' or setup['code']!=source
                or (setup['rows'],setup['bytes'])!=expected[:2]
                or any((e['requested'],e['parts'],e['app'])!=(n,p,setup['app']) for e in events)):
            raise ValueError('Unexpected configuration '+config)
        verified=events[2:-1:2]
        for i,e in enumerate(verified):
            if (not e['stable'] or e['iteration']!=i or e['warmup']!=(i==0)
                    or (e['pairs'],e['regions'])!=expected[2:] or not e['seconds']>0):
                raise ValueError('Invalid allocation or output '+config)
        times=[e['seconds'] for e in verified[1:]]
        trials[config]=dict(median=statistics.median(times),low=min(times),high=max(times),
                            hosts=[e['hosts'] for e in verified[1:]],app=setup['app'],
                            rows=setup['rows'],compressed_bytes=setup['bytes'],repetitions=len(times))
    full=trials['2-4']['median']
    speedup=trials['1-4']['median']/full
    return dict(trials=trials,executor_speedup=speedup,executor_efficiency=speedup/2,
                approximate_weak_efficiency=trials['1-2']['median']/full)


if __name__=='__main__':
    print(json.dumps(summarize(Path(sys.argv[1])),indent=2))
