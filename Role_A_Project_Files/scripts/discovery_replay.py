import collections,csv,datetime,gzip,hashlib,json
from pathlib import Path
UTC=datetime.timezone.utc
def instant(s):
    return datetime.datetime.strptime(s,'%Y%m%d%H%M%S').replace(tzinfo=UTC)
def key(row):
    return row.split()[-1].rsplit('/',1)[-1]
def manifest_releases(path):
    releases=collections.defaultdict(dict)
    for row in path.read_text().splitlines():
        name=key(row)
        releases[name[:14]][name]=row
    return releases

def reconcile(releases,after,through):
    result=[]
    until=instant(through)
    t=instant(after)+datetime.timedelta(minutes=15)
    while t<=until:
        stamp=t.strftime('%Y%m%d%H%M%S')
        files=releases.get(stamp,{})
        if len(files)!=2:
            raise ValueError(f'Incomplete Events/Mentions manifest for {stamp}')
        result.extend(files[n] for n in sorted(files))
        t+=datetime.timedelta(minutes=15)
    return result

def envelopes(day,records,cap,clock,speed):
    import zipfile
    for desc in records:
        size,md5,url=desc.split()
        name=key(desc)
        stamp=instant(name[:14])
        scheduled=clock+(stamp-instant(day+'000000'))/speed
        with zipfile.ZipFile(Path('backfill-input')/day/name) as z, z.open(z.infolist()[0]) as f:
            for i,data in enumerate(f,1):
                if i>cap: break
                event=data.split(b'\t',1)[0].decode('ascii')
                yield dict(version=1, dataset='mentions' if 'mentions' in name else 'events', key=event,
                           record_id=f'{name}:{md5}:{i}', available_utc=stamp.isoformat(),
                           replay_utc=scheduled.isoformat(),payload_sha256=hashlib.sha256(data).hexdigest(),
                           source_file=name,md5=md5,line=i)
def main():
    day='20240325'
    releases=manifest_releases(Path('backfill-'+day+'.txt'))
    after='20240324234500'
    through=day+'010000'
    recovered=reconcile(releases,after,through)
    usual=[]
    for stamp in sorted(releases)[:5]:
        usual.extend(reconcile(releases,after,stamp))
        after=stamp
    assert recovered==usual and len(recovered)==10
    broken=dict(releases)
    del broken[day+'003000']
    try:
        reconcile(broken,'20240324234500',through)
    except ValueError: pass
    else: raise AssertionError('A missing release was not reported')
    clock=instant('20261128000000')
    def encode(rows):
        return [json.dumps(record,sort_keys=True) for record in envelopes(day,rows,10,clock,60)]
    normal=encode(usual)
    retried=encode(recovered)
    assert normal==retried
    keys=[json.loads(r)['record_id'] for r in retried]
    assert len(keys)==len(set(keys))
    Path('replay-envelopes.jsonl').write_text('\n'.join(retried)+'\n')
    print('DISCOVERY_REPLAY_OK releases=5 files=10 unique_records=',len(keys),'speed=60 deterministic=yes detected_missing=yes')
if __name__=='__main__': main()
