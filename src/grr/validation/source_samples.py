import urllib.request,urllib.parse,json,concurrent.futures,hashlib
from pathlib import Path
out=Path('reports/person3/source-samples');out.mkdir(exist_ok=True)
base='https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/'
jobs=[]
for kind,layer,field,ref,id in [('port','Daily_Ports_Data','portcalls','PortWatch_ports_database','port1325'),('chokepoint','Daily_Chokepoints_Data','n_total','PortWatch_chokepoints_database','chokepoint1')]:
 jobs.append((kind+'-asset',ref,{'where':f"portid = '{id}'",'outFields':'*','returnGeometry':'true','outSR':4326,'f':'json'}))
 jobs.append((kind+'-asset-metadata',ref,None))
 jobs.append((kind+'-traffic-metadata',layer,None))
 for day,nextday in [(25,26),(26,27),(27,28)]:
  w=f"date >= TIMESTAMP '2024-03-{day} 00:00:00' AND date < TIMESTAMP '2024-03-{nextday} 00:00:00'"
  jobs.append((f'{kind}-count-{day}',layer,{'where':w,'returnCountOnly':'true','f':'json'}))
 w="date >= TIMESTAMP '2024-03-25 00:00:00' AND date < TIMESTAMP '2024-03-27 00:00:00'"
 jobs.append((kind+'-traffic-sample',layer,{'where':w,'outFields':'portid,date,'+field,'f':'json','resultRecordCount':1}))
def run(x):
 name,l,p=x;url=base+l+'/FeatureServer/0'+('/query' if p else '')+'?'+urllib.parse.urlencode(p or {'f':'json'})
 try:
  raw=urllib.request.urlopen(url,timeout=25).read();d=json.loads(raw)
  if 'error' in d:raise ValueError(d['error'])
  (out/(name+'.json')).write_bytes(raw);return dict(name=name+'.json',url=url,sha256=hashlib.sha256(raw).hexdigest(),status='retrieved')
 except Exception as e:return dict(name=name+'.json',url=url,status='failed',error=str(e))
with concurrent.futures.ThreadPoolExecutor(8) as ex:r=list(ex.map(run,jobs))
(out/'manifest.json').write_text(json.dumps(dict(mode='real source sample',attribution='IMF PortWatch / UN Global Platform',receipts=r),indent=2))
print(r)
