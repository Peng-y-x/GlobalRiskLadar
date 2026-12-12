from pathlib import Path
from datetime import datetime,timedelta
from collections import defaultdict
import hashlib,json,re,gzip
p=Path.home()/'global-risk-radar/pilot/run-gg2dpjlc/masterfilelist.txt.gz'
sha=hashlib.sha256(p.read_bytes()).hexdigest()
assert sha=='17a6cc5ac4ef0c5e67ba358960d5ff412ca8f4df1c5bc074a754bf07dec0fb5d'
windows={'core':('20220628','20250101'),'gkg':('20230801','20240501')}
data=defaultdict(dict)
for l in gzip.open(p,'rt',errors='replace'):
 m=re.fullmatch(r'(\d+) ([0-9a-f]{32}) https?://data.gdeltproject.org/gdeltv2/(\d{14})\.(export|mentions|gkg)\.csv\.zip',l.strip(),re.I)
 if not m:continue
 n,md,t,f=m.groups();f=f.lower();d=t[:8];k='gkg' if f=='gkg' else 'core'
 a,b=windows[k]
 if not a<=d<b:continue
 key=(t,f)
 assert key not in data[k] or data[k][key]==l
 data[k][key]=l
summary={'eval_utc':['20240101','20250101'],'warmup_days':552,'case':'Baltimore','end_exclusive':True,'master_sha256':sha}
for k,(a,b) in windows.items():
 out=Path('manifest')/k;out.mkdir(parents=True)
 dt=datetime.strptime(a,'%Y%m%d');gaps=[];size=count=0;h=hashlib.sha256()
 while dt.strftime('%Y%m%d')<b:
  d=dt.strftime('%Y%m%d');lines=[]
  for i in range(96):
   t=(dt+timedelta(minutes=15*i)).strftime('%Y%m%d%H%M%S')
   for f in (['gkg'] if k=='gkg' else ['export','mentions']):
    l=data[k].get((t,f))
    if not l:gaps.append(t+'\t'+f+'\n');continue
    lines.append(l);size+=int(l.split()[0]);count+=1;h.update(l.encode())
  (out/(d+'.txt')).write_text(''.join(lines));dt+=timedelta(days=1)
 assert count==len(data[k])
 Path('manifest',k+'-gaps.tsv').write_text(''.join(gaps))
 summary[k]=dict(start=a,end=b,days=len(list(out.glob('*.txt'))),listed=count,missing=len(gaps),zip_bytes=size,sha256=h.hexdigest())
Path('manifest/scope.json').write_text(json.dumps(summary,indent=2))
print(json.dumps(summary,indent=2))
