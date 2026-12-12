from pathlib import Path
from datetime import datetime,timezone
import json,os
print('Global Risk Radar |',Path.cwd().name,'|',datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC'))
for name in ('core','gkg','stage','publish'):
 pid=int(Path(name+'.pid').read_text());print(name,pid,'running' if Path('/proc/'+str(pid)).exists() else 'stopped',end='   ')
print()
scope=json.loads(Path('manifest/scope.json').read_text())
for k in ('core','gkg'):
 q=scope[k];raw=sorted(Path('raw',k).glob('*.json'));pub=list(Path('published',k).glob('*.json'))
 files=rows=reused=0
 for p in raw:
  obj=json.loads(p.read_text());files+=len(obj['files']);rows+=obj['rows'];reused+=sum(x['origin']=='reused' for x in obj['files'])
 print(k.upper(),'UTC',q['start'],'to',q['end'],'exclusive | source gaps',q['missing'])
 print('  Verified daily bundles',len(raw),'/',q['days'],'| ZIPs',files,'/',q['listed'],'| reused',reused,'| rows',format(rows,','))
 print('  HDFS staged',len(list(Path('ready',k).glob('*.json'))),'| Delta released',len(pub),'| released rows',format(sum(json.loads(f.read_text())['rows_accepted'] for f in pub),','))
 errors=sorted(p for p in Path('raw',k).glob('*.errors') if not p.with_suffix('.json').exists())
 missing=[(p.stem,json.loads(p.read_text())) for p in errors]
 pending=sum(len(x) for _,x in missing)
 http=sum(s.get('status') in (404,410) for _,x in missing for s in x)
 print('  Pending repair:',len(missing),'days,',pending,'files,',http,'HTTP 404/410 | excluded from releases')
 if missing:print('  Dates (file count):',' '.join(d+'('+str(len(x))+')' for d,x in missing[:12]))
 pid=int(Path(k+'.pid').read_text());proc=Path('/proc',str(pid))
 log=Path(k+'.log').read_text().splitlines()
 if not proc.exists() and len(raw)<q['days']:
  print('  INCOMPLETE: review',k+'.log','before resuming')
 elif proc.exists() and log and 'validating existing receipts' in log[-1]:
  for fd in (proc/'fd').glob('*'):
   try:target=os.readlink(fd)
   except OSError:continue
   if '/raw/'+k+'/' in target and target.endswith('.zip'):print('  Rechecking',Path(target).name)
 print('  Latest:',log[-1][:145] if log else 'starting')
print('Recent HDFS checks')
for l in [x for x in Path('stage.log').read_text().splitlines() if 'HDFS_VERIFIED' in x][-3:]:print(l)
print('Recent Spark releases')
for l in [x for x in Path('publish.log').read_text().splitlines() if 'BRONZE_OK' in x][-5:]:print(l)
