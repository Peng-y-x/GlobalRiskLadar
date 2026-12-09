from pathlib import Path
import getpass,io,os,fcntl,zipfile,time,subprocess,hashlib,json,shutil,tempfile
from datetime import datetime,timedelta
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.fs as fs
from bronze import sha,identity,utcnow,sources
home='/user/'+getpass.getuser()
root=home+'/global-risk-radar/formal/'+Path.cwd().name
lock=open('stage.lock','w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
h=fs.HadoopFileSystem('default',0,replication=1)
def exists(p):return h.get_file_info(p).type!=fs.FileType.NotFound
def digest(f):
 hh=hashlib.sha256()
 while buf:=f.read(2**20):hh.update(buf)
 return hh.hexdigest()
def put(src,dst):
 with src.open('rb') as f:expected=digest(f)
 if not exists(dst):
  t=dst+'.upload-'+str(time.time_ns())
  with src.open('rb') as f,h.open_output_stream(t) as w:shutil.copyfileobj(f,w,2**20)
  with h.open_input_stream(t) as f:assert digest(f)==expected
  h.move(t,dst)
 else:
  with h.open_input_stream(dst) as f:assert digest(f)==expected
def stage(path,k,d):
 m=json.loads(path.read_text());z=path.with_suffix('.zip');manifest=Path('manifest')/k/(d+'.txt')
 assert sha(manifest.read_bytes())==m['manifest_sha256']
 with z.open('rb') as f:assert digest(f)==m['bundle_sha256']
 entries=sources(manifest) if manifest.stat().st_size else []
 assert len(entries)==len(m['files'])
 dest=root+'/'+k+'/'+d
 h.create_dir(dest,recursive=True)
 put(path,dest+'/receipt.json')
 if not m['rows']:
  print('NO_DATA',k,d);return
 release='gdelt-'+d+'-'+k+'-v1';stamp=m['verified_utc'];run=Path.cwd().name
 common=dict(schema_version='grr.bronze.v1',release_id=release,ingest_run_id=run,ingested_utc=stamp)
 files=[];buf=[];part=0;size=0
 with tempfile.TemporaryDirectory(dir='.') as t:
  t=Path(t);h.create_dir(dest+'/bronze_records')
  def flush():
   nonlocal buf,part
   if not buf:return
   file=t/('part-%04d.parquet'%part)
   pq.write_table(pa.Table.from_pylist(buf),file,compression='zstd',compression_level=3,use_dictionary=[x for x in buf[0] if x not in ('record_id','payload_sha256','raw_payload','line_no')])
   buf=[];part+=1
   put(file,dest+'/bronze_records/'+file.name)
  with zipfile.ZipFile(z) as pack:
   for s,r in zip(entries,m['files']):
    assert s['file_id']==r['file_id'];b=pack.read(s['filename']);assert sha(b)==r['sha256']
    with zipfile.ZipFile(io.BytesIO(b)) as archive:
     member=r['archive_member'];fid=s['file_id'];dig=hashlib.sha256();n=rawlen=0
     columns=dict(common,feed=s['feed'],file_id=fid,canonical_url=s['canonical_url'],manifest_md5=s['manifest_md5'],archive_member=member,available_utc=s['available_utc'])
     prefix=json.dumps([fid,member],ensure_ascii=False,separators=(',',':'))[:-1].encode()+b','
     with archive.open(member) as lines:
      for n,line in enumerate(lines,1):
       rid=hashlib.sha256(prefix+str(n).encode()+b']').digest();payload=hashlib.sha256(line).digest()
       if n==1:assert rid.hex()==identity(fid,member,n)
       dig.update(rid+payload);rawlen+=len(line);size+=len(line)+128
       buf.append(dict(columns,line_no=n,record_id=rid.hex(),payload_sha256=payload.hex(),raw_payload=line))
       if size>=96*1024**2 or len(buf)>=120000:flush();size=0
     assert n==r['rows'] and rawlen==r['raw_bytes']
     files.append(dict(s,archive_member=member,rows=n,rejected=0,raw_bytes=rawlen,content_digest=dig.hexdigest()))
  flush()
  pq.write_table(pa.Table.from_pylist(files),t/'source_files.parquet')
  put(t/'source_files.parquet',dest+'/source_files.parquet')
  cutoff=(datetime.strptime(d,'%Y%m%d')+timedelta(days=1)).strftime('%Y-%m-%dT00:00:00Z')
  info=dict(common,files=files,source_manifest_sha256=m['manifest_sha256'],source_files_path=dest+'/source_files.parquet',bronze_path=dest+'/bronze_records',rows_expected=m['rows'],file_count=len(files),input_cutoff_exclusive=cutoff,missing_slots=m['missing'],data_mode='real',parts=part)
  (t/'stage.json').write_text(json.dumps(info));put(t/'stage.json',dest+'/stage.json')
  (Path('ready')/k/(d+'.tmp')).write_text(json.dumps(info));(Path('ready')/k/(d+'.tmp')).replace(Path('ready')/k/(d+'.json'))
  print(utcnow(),'HDFS_VERIFIED',k,d,m['rows'],part,sum(q.size for q in h.get_file_info(fs.FileSelector(dest+'/bronze_records')) if q.path.endswith('.parquet')))
for k in ['core','gkg']:Path('ready',k).mkdir(exist_ok=True,parents=True)
done=set();last=0
while not Path('PAUSE').exists():
 if time.time()-last>240:
  q=subprocess.check_output(['hdfs','dfs','-count','-q',home],text=True).split()
  print(utcnow(),'QUOTA_LEFT',q[3]);last=time.time()
  if int(q[3])<55*1024**3 or int(q[1])<15000:raise RuntimeError('HDFS reserve')
 work=[]
 for k in ['core','gkg']:
  for path in Path('raw',k).glob('*.json'):
   d=path.stem
   if (k,d) in done or Path('ready',k,path.name).exists():continue
   work.append((path.stat().st_mtime,k,d,path))
 if work:
  _,k,d,path=min(work);print(utcnow(),'STAGING',k,d);stage(path,k,d);done.add((k,d))
 elif all(len(list(Path('raw',k).glob('*.json')))==json.loads(Path('manifest/scope.json').read_text())[k]['days'] for k in ['core','gkg']):print('STAGING_COMPLETE');break
 else:time.sleep(15)
