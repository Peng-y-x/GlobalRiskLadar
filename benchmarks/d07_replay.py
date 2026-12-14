"""Run from the repo root against the disposable D07 containers only."""
import hashlib, json, math, os, sys, threading, time, uuid
from pathlib import Path
import duckdb, psycopg, confluent_kafka as kafka
from confluent_kafka.admin import AdminClient, NewTopic
sys.path.insert(0,'src')
from grr.transform.risk import combine
from time import monotonic as now

conf={'bootstrap.servers':'127.0.0.1:19092'}
root=Path('data/local/p4-16692')
inventory=hashlib.sha256((root/'SHA256SUMS').read_bytes()).hexdigest()
if inventory!='0dc2269d73ce4fd151338e77766fb2675b57120d273742cc0be87253f6b7e9a6':
    raise ValueError('Wrong inventory')
for line in (root/'SHA256SUMS').read_text().splitlines():
    checksum,name=line.split(None,1)
    if name.endswith('.parquet') and Path(name).parent.name in ('core_baselines','persistence_baselines','risk_scores'):
        if hashlib.sha256((root/name).read_bytes()).hexdigest()!=checksum:
            raise ValueError('Input mismatch')
rows=duckdb.sql(f"""
WITH z AS (SELECT region_kind,region_id,component,z_value FROM '{root}/data/core_baselines/*.parquet'
 UNION ALL SELECT region_kind,region_id,component,z_value FROM '{root}/data/persistence_baselines/*.parquet')
SELECT region_kind, region_id, max(z_value) FILTER(component='V'), max(z_value) FILTER(component='S'),
 max(z_value) FILTER(component='T'),max(z_value) FILTER(component='P'),score
FROM z JOIN '{root}/data/risk_scores/*.parquet' USING(region_kind,region_id)
WHERE variant='core' AND feature_day=DATE '2024-03-25' GROUP BY ALL ORDER BY 1,2""").fetchall()
N=len(rows)
if N!=4722 or sum(r[-1]!=None for r in rows)!=389:
    raise ValueError('Unexpected snapshot')
run='d07'+uuid.uuid4().hex
folder=Path('outputs/benchmarks')/run
folder.mkdir(parents=True)
print(folder,flush=True)
def connect():
    return psycopg.connect(host='127.0.0.1',port=15437,user='postgres',dbname='postgres',password=os.environ['D07_PASSWORD'],autocommit=True)
db,reader=connect(),connect()
db.execute('CREATE SCHEMA '+run)
for c in (db,reader):
    c.execute('SET search_path TO '+run)
db.execute('CREATE TABLE published(topic text, seq int, kind text, id text, score double precision, PRIMARY KEY(topic,seq),UNIQUE(topic,kind,id))')
admin=AdminClient(conf)
def campaign(rate,restart):
    topic=run+'-'+str(rate)+'-'+str(int(restart))
    admin.create_topics([NewTopic(topic,1,1)],request_timeout=15)[topic].result()
    producer=kafka.Producer({**conf,'linger.ms':3,'acks':'all','enable.idempotence':True})
    producer.list_topics(topic,timeout=15)
    def open_reader(offset):
        c=kafka.Consumer({**conf,'group.id':topic,'enable.auto.commit':False,'enable.auto.offset.store':False,
                          'fetch.wait.max.ms':20,'auto.offset.reset':'earliest'})
        c.assign([kafka.TopicPartition(topic,0,offset)])
        return c
    c=open_reader(0)
    sent=[]
    errors=[]
    def send():
        try:
            start=now()
            for i,row in enumerate(rows):
                delta=start+i/rate-now()
                if delta>0: time.sleep(delta)
                sent.append(now())
                producer.produce(topic,json.dumps(row[:-1]),on_delivery=lambda err,msg:errors.append(str(err)) if err else None)
                producer.poll(0)
            if producer.flush(15):errors.append('unacknowledged')
        except Exception as e:
            errors.append(str(e))
    thread=threading.Thread(target=send)
    thread.start()
    seen=0
    duplicates=0
    restart_at=None
    recovered=None
    times=[]
    batches=[]
    deadline=now()+90
    while seen<N:
        if errors or now()>deadline:raise RuntimeError(errors or 'drain timeout')
        msgs=c.consume(100,timeout=0.1)
        if not msgs:continue
        if any(m.error() for m in msgs):raise ValueError('Kafka error')
        ids=[m.offset() for m in msgs]
        if ids!=list(range(ids[0],ids[0]+len(ids))) or ids[0]>seen:raise ValueError('Gap')
        values=[]
        for m in msgs:
            kind,key,*z=json.loads(m.value())
            values.append([topic,m.offset(),kind,key,combine(z)['score']])
        db.execute('INSERT INTO published SELECT * FROM unnest(%s::text[],%s::int[],%s::text[],%s::text[],%s::float8[]) ON CONFLICT(topic,seq) DO NOTHING',list(map(list,zip(*values))))
        commit=now()
        result=reader.execute('SELECT seq,kind,id,score FROM published WHERE topic=%s AND seq BETWEEN %s AND %s ORDER BY seq',(topic,ids[0],ids[-1])).fetchall()
        visible=now()
        if len(result)!=len(ids):raise ValueError('Missing rows')
        for i,k,key,val in result:
            expected=rows[i][-1]
            if (k,key)!=rows[i][:2] or (val is None)!=(expected is None) or (val is not None and not math.isclose(val,expected,abs_tol=1e-9,rel_tol=0)):
                raise ValueError('Reference mismatch')
            if i<seen: duplicates+=1
            else: times.append((i,sent[i],commit,visible))
        seen=max(seen,ids[-1]+1)
        high=c.get_watermark_offsets(kafka.TopicPartition(topic,0),timeout=5)[1]
        batches.append(dict(end=seen,lag=high-seen,backlog=len(sent)-seen,at=visible-sent[0]))
        if restart and restart_at is None and seen>=N//2:
            restart_at=now()
            c.close()
            c=open_reader(kafka.OFFSET_STORED)
            continue
        c.commit(offsets=[kafka.TopicPartition(topic,0,seen)],asynchronous=False)
        if restart_at is not None and recovered is None:recovered=now()-restart_at
    thread.join()
    tp=kafka.TopicPartition(topic,0)
    high=c.get_watermark_offsets(tp,timeout=5)[1]
    offset=c.committed([tp],timeout=5)[0].offset
    c.close()
    if errors or offset!=N or high!=N or len(times)!=N or bool(duplicates)!=restart or db.execute('SELECT count(*) FROM published WHERE topic=%s',(topic,)).fetchone()[0]!=N:
        raise ValueError('Incomplete delivery or restart')
    lat=sorted((t[2]-t[1])*1000 for t in times)
    vis=sorted((t[3]-t[1])*1000 for t in times)
    def pct(v,p):return v[math.ceil(p*len(v))-1]
    record=dict(topic=topic,requested=rate,restart=restart,records=N,numeric=389,
        offered=(N-1)/(sent[-1]-sent[0]),published=N/(times[-1][2]-sent[0]),
        p50_ms=pct(lat,.50),p95_ms=pct(lat,.95),p99_ms=pct(lat,.99),readback_p95_ms=pct(vis,.95),
        peak_sampled_lag=max(b['lag'] for b in batches),end_lag=high-offset,
        outstanding_at_last_send=N-sum(t[2]<=sent[-1] for t in times),
        drain_ms=(times[-1][2]-sent[-1])*1000,redeliveries=duplicates,recovery_s=recovered)
    (folder/(topic+'.json')).write_text(json.dumps(dict(batches=batches,times=times)))
    print(record,flush=True)
    return record
summary=dict(inventory=inventory,code=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
             client=kafka.version()[0],runs=[])
for rate,restart in [(250,False),(1000,False),(5000,False),(20000,False),(1000,True)]:
    summary['runs'].append(campaign(rate,restart))
    (folder/'results.json').write_text(json.dumps(summary,indent=2))
print('D07_LOCAL_OK',folder)
