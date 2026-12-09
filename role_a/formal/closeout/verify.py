from pathlib import Path as P
import json, hashlib, csv, datetime as dt, collections, os
import pyarrow.fs as fs
assert __debug__ and P.cwd().name=='formal-2024-22yH5g' and P('PAUSE').exists()
for n in ('core','gkg','stage','publish'):
 assert not P('/proc',P(n+'.pid').read_text().strip()).exists(),n
out=P('closeout')
root='/user/yp2933_nyu_edu/global-risk-radar/formal/'+P.cwd().name
h=fs.HadoopFileSystem('default',0)
def read(p):
 with h.open_input_stream(p) as f:return f.read()
def load(p):return json.loads(P(p).read_bytes())
scope=load('manifest/scope.json')
skip={'20221110':16,'20221111':150,'20230323':14}
rows=[];errors=[];stats={};excluded=[];byfeed=collections.Counter()
for k in ['core','gkg']:
 sc=scope[k]; excluded_days=set(skip) if k=='core' else set()
 start=dt.datetime.strptime(sc['start'],'%Y%m%d')
 days=[(start+dt.timedelta(days=i)).strftime('%Y%m%d') for i in range(sc['days'])]
 assert (start+dt.timedelta(days=len(days))).strftime('%Y%m%d')==sc['end']
 assert {p.stem for p in P('manifest',k).glob('*.txt')}==set(days)
 for folder in ['raw','ready','published']:
  assert {p.stem for p in P(folder,k).glob('*.json')}==set(days)-excluded_days,folder
 gaps=collections.Counter(x[:8] for x in P('manifest',k+'-gaps.tsv').read_text().splitlines())
 assert sum(gaps.values())==sc['missing']
 digest=hashlib.sha256();listed=0
 for i,d in enumerate(days):
  raw=P('manifest',k,d+'.txt').read_bytes();digest.update(raw)
  items={x.split()[2].split('/')[-1]:(int(x.split()[0]),x.split()[1]) for x in raw.decode().splitlines()}
  listed+=len(items)
  assert len(items)+gaps[d]==(192 if k=='core' else 96),(k,d)
  if d in excluded_days:
   err=load(P('raw',k,d+'.errors'))
   assert len(err)==len(set(x['failed'] for x in err))==skip[d]
   assert all(x['failed'] in items and x['status'] in (404,410) for x in err)
   errors.extend(err);excluded.append([d,len(items),len(err),len(items)-len(err),gaps[d]])
   continue
  a,b,c=[load(P(t,k,d+'.json')) for t in ('raw','ready','published')]
  assert a['day']==d and a['kind']==k and a['manifest_sha256']==b['source_manifest_sha256']==hashlib.sha256(raw).hexdigest(),d
  assert all(c[key]==val for key,val in b.items()),d
  assert c['release_id']==f'gdelt-{d}-{k}-v1' and c['ingest_run_id']==P.cwd().name and c['data_mode']=='real'
  assert c['delta_version']==c['rows_rejected']==0 and c['missing_slots']==gaps[d]==a['missing']
  assert a['rows']==c['rows_expected']==c['rows_accepted']==c['raw_payload_count']==sum(x['rows'] for x in c['files']),d
  for obj in (a,c):
   assert len(obj['files'])==c['file_count']==len(items) and {x['filename']:(x['zip_bytes'],x['manifest_md5']) for x in obj['files']}==items,(k,d)
  assert {x['file_id']:x['rows'] for x in a['files']}=={x['file_id']:x['rows'] for x in c['files']},d
  dest=f'{root}/{k}/{d}';bronze=dest+'/bronze_records'
  assert c['bronze_path']==bronze and c['source_files_path']==dest+'/source_files.parquet'
  assert json.loads(read(dest+'/release.json'))==c,(k,d,'HDFS release')
  assert h.get_file_info(c['source_files_path']).size>0
  actions=[json.loads(line) for line in read(bronze+'/_delta_log/00000000000000000000.json').splitlines()]
  files={r['add']['path']:r['add']['size'] for r in actions if 'add' in r}
  assert len(files)==c['parts'] and all(v>0 for v in files.values())
  actual={P(x.path).name:x.size for x in h.get_file_info(fs.FileSelector(bronze)) if x.path.endswith('.parquet')}
  assert actual==files,(k,d,'Delta inventory')
  phase='case' if k=='gkg' else ('evaluation' if d>='20240101' else 'warmup')
  for x in c['files']:byfeed[phase+'_'+x['feed']]+=x['rows']
  rows.append([k,d,phase,c['rows_accepted'],len(items),gaps[d],len(files),sum(files.values()),dest+'/release.json',c['delta_version'],c['application_id']])
  if i%100==0:print('CHECKED',k,d,len(rows),flush=True)
 assert digest.hexdigest()==sc['sha256'] and listed==sc['listed']
for phase in ('warmup','evaluation','case'):
 subset=[r for r in rows if r[2]==phase]
 stats[phase]=dict(days=len(subset),rows=sum(r[3] for r in subset),zips=sum(r[4] for r in subset),source_gaps_on_released_days=sum(r[5] for r in subset),parts=sum(r[6] for r in subset),parquet_bytes=sum(r[7] for r in subset))
assert [stats[p]['days'] for p in ('warmup','evaluation','case')]==[549,366,274]
assert sum(r[3] for r in rows)==sum(byfeed.values())==452939604 and len(errors)==180
def table(name,header,records):
 with (out/name).open('w',newline='') as f:
  w=csv.writer(f);w.writerow(header.split());w.writerows(records)
table('releases.csv','kind date_utc phase rows zip_count upstream_gaps parquet_parts parquet_bytes release_json delta_version spark_app',rows)
table('excluded.csv','date_utc listed failed withheld upstream_gaps',excluded)
table('http_failures.csv','filename status reason checked_utc',[[x[t] for t in ('failed','status','reason','checked_utc')] for x in errors])
summary=dict(run=P.cwd().name,status='CLOSED_WITH_EXCLUSIONS',verified_utc=dt.datetime.now(dt.timezone.utc).isoformat(),scope=scope,phases=stats,feed_rows=dict(byfeed),excluded_warmup_days=skip,http_status_counts=dict(collections.Counter(x['status'] for x in errors)),total_rows=sum(byfeed.values()),release_count=len(rows),rejected_rows=0,verification='Local raw, ready and published receipts reconciled to frozen manifests. HDFS release JSON matched. Delta v0 file names and sizes matched HDFS. Row and payload checks from original Spark publication. No full payload rescan at closeout.')
(out/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
print(stats,dict(byfeed),excluded,summary['http_status_counts'])
print('CLOSEOUT_VERIFIED',len(rows),summary['total_rows'])
