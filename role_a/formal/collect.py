import time,sys,os,threading,hashlib,requests,shutil,json,zipfile,io,fcntl,random
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from bronze import sources,utcnow,sha
kind=sys.argv[1]
assert kind in ('core','gkg')
base=Path('raw')/kind;base.mkdir(exist_ok=True,parents=True)
lock=open(base/'job.lock','w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
pilot=Path.home()/'global-risk-radar/pilot/run-gg2dpjlc/backfill-input'
old=Path.home()/'global-risk-radar/role-a-gPJry5/20240327-first-hour/input'
pool=ThreadPoolExecutor(3 if kind=='core' else 1)
state=threading.local();gate=threading.Lock();nxt=0
def fetch(s):
 global nxt
 name=s['filename'];cache=base/'pending'/name[:8]/name
 cache.parent.mkdir(exist_ok=True,parents=True)
 if not hasattr(state,'session'):state.session=requests.Session()
 for i in range(5):
  try:
   origin='network'
   for opt in (cache,pilot/name[:8]/name,old/name):
    if opt.is_file():
     buf=opt.read_bytes()
     if len(buf)==s['zip_bytes'] and hashlib.md5(buf).hexdigest()==s['manifest_md5']:
      origin='reused';break
   else:
    with gate:
     time.sleep(max(0,nxt-time.monotonic()));nxt=time.monotonic()+(.22 if kind=='core' else .55)
    with state.session.get(s['canonical_url'],timeout=(12,60)) as r:
     if r.status_code==429:
      with gate:nxt=max(nxt,time.monotonic()+max(60,int(r.headers.get('Retry-After','60'))))
     if r.status_code in (404,410):
      print(utcnow(),'UNAVAILABLE',name,r.status_code)
      return dict(failed=name,status=r.status_code,reason='http_missing',checked_utc=utcnow())
     r.raise_for_status();buf=r.content
   if len(buf)!=s['zip_bytes'] or hashlib.md5(buf).hexdigest()!=s['manifest_md5']:raise ValueError('size/md5')
   with zipfile.ZipFile(io.BytesIO(buf)) as z:
    if len(z.infolist())!=1 or z.infolist()[0].file_size>512*1024**2:raise ValueError('shape')
    member=z.infolist()[0];raw=z.read(member)
   rows=raw.count(b'\n')+int(bool(raw) and not raw.endswith(b'\n'))
   if not cache.exists() or origin=='network':cache.write_bytes(buf)
   return dict(s,rows=rows,raw_bytes=len(raw),archive_member=member.filename,origin=origin,sha256=sha(buf),verified_utc=utcnow())
  except Exception as exc:
   if isinstance(exc,OSError) and not isinstance(exc,requests.RequestException):raise
   failure=dict(failed=name,status=getattr(getattr(exc,'response',None),'status_code',None),reason=type(exc).__name__,detail=str(exc)[:180],checked_utc=utcnow())
   print(utcnow(),'RETRY',name,i,str(exc)[:160])
   if i<4:time.sleep(2**i+random.random())
 return failure
def day(m):
 d=m.stem;zpath=base/(d+'.zip');receipt=base/(d+'.json')
 if receipt.exists():
  rec=json.loads(receipt.read_text())
  if rec['manifest_sha256']!=sha(m.read_bytes()) or rec['bundle_sha256']!=hashlib.file_digest(zpath.open('rb'),'sha256').hexdigest():raise RuntimeError('receipt conflict '+d)
  return True
 if Path('PAUSE').exists() or shutil.disk_usage('.').free<100*1024**3:raise RuntimeError('pause or disk reserve')
 items=sources(m) if m.stat().st_size else []
 print(utcnow(),'BEGIN',kind,d,len(items))
 results=[]
 for j in range(0,len(items),24):
  batch=list(pool.map(fetch,items[j:j+24]));results+=batch
  print(utcnow(),d,'checked',len(results),'of',len(items),'failed',sum('failed' in s for s in results))
  if len(batch)>=10 and all('failed' in s and s.get('reason')!='http_missing' for s in batch):
   print(utcnow(),'TRANSIENT_OUTAGE',d,'cooldown 120s; defer rest of day')
   results.extend(dict(failed=x['filename'],reason='deferred',checked_utc=utcnow()) for x in items[j+24:])
   time.sleep(120)
   break
 if any('failed' in s for s in results):
  failures=[s for s in results if 'failed' in s]
  err=base/(d+'.errors');temp=base/(d+'.errors.tmp')
  temp.write_text(json.dumps(failures,indent=2));temp.replace(err)
  print(utcnow(),'DEFERRED',kind,d,'missing',len(failures),'verified_cached',len(results)-len(failures))
  return False
 pending=base/'pending'/d;tmp=zpath.with_suffix('.part')
 with zipfile.ZipFile(tmp,'w',compression=zipfile.ZIP_STORED) as z:
  for s in results:z.write(pending/s['filename'],s['filename'])
 with zipfile.ZipFile(tmp) as z:
  for s in results:
   if sha(z.read(s['filename']))!=s['sha256']:raise ValueError('readback')
 tmp.replace(zpath)
 meta=dict(day=d,kind=kind,manifest_sha256=sha(m.read_bytes()),bundle_sha256=hashlib.file_digest(zpath.open('rb'),'sha256').hexdigest(),rows=sum(s['rows'] for s in results),files=results,missing=(192 if kind=='core' else 96)-len(items),verified_utc=utcnow())
 tmp.write_text(json.dumps(meta));tmp.replace(receipt)
 err=base/(d+'.errors')
 if err.exists():err.replace(base/(d+'.resolved-'+str(time.time_ns())))
 for s in results:(pending/s['filename']).unlink()
 print(utcnow(),'VERIFIED',kind,d,len(results),meta['rows'],'reused',sum(s['origin']=='reused' for s in results),'missing',meta['missing'])
 return True
def order(m):
 d=m.stem
 if '20240325'<=d<='20240327':return (0,d)
 return (1,d)
todo=sorted((Path('manifest')/kind).glob('*.txt'),key=order)
scope=json.loads(Path('manifest/scope.json').read_text())[kind]
assert len(todo)==scope['days'] and sha(b''.join(m.read_bytes() for m in sorted(todo)))==scope['sha256']
print(utcnow(),'RESUME_V3',kind,'validating existing receipts')
for attempt in range(3):
 todo=[m for m in todo if not day(m)]
 if not todo:break
 if attempt<2:
  delay=(90,600)[attempt]
  print(utcnow(),'REPAIR',len(todo),'wait',delay);time.sleep(delay)
print(utcnow(),'COMPLETE' if not todo else 'UNRESOLVED',[m.stem for m in todo])
sys.exit(int(bool(todo)))
