import csv, hashlib,sys,threading,zipfile
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
clients=threading.local()
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
day=sys.argv[1]
dest=Path('backfill-input')/day
dest.mkdir(parents=True,exist_ok=True)
def fetch(line):
    size,md5,url=line.split()
    if not url.startswith('http://data.gdeltproject.org/gdeltv2/'+day): raise ValueError(url)
    name=url.rsplit('/',1)[-1]
    path=dest/name
    existed=path.is_file()
    src=path if existed else path.with_suffix('.part')
    if not existed:
        if not hasattr(clients,'session'):
            clients.session=requests.Session()
            retry=Retry(total=3,backoff_factor=1,status_forcelist=[429,500,502,503,504])
            clients.session.mount('https://',HTTPAdapter(max_retries=retry))
        with clients.session.get('https'+url[4:],stream=True,timeout=(12,45)) as resp:
            resp.raise_for_status()
            with src.open('wb') as out:
                for chunk in resp.iter_content(1<<18): out.write(chunk)
    with src.open('rb') as f: actual=hashlib.file_digest(f,'md5').hexdigest()
    if actual!=md5.lower() or src.stat().st_size!=int(size): raise ValueError(name)
    with zipfile.ZipFile(src) as z:
        assert len(z.infolist())==1 and z.infolist()[0].file_size<512*1024**2
        with z.open(z.infolist()[0]) as f: count=sum(1 for _ in f)
    if not existed: src.replace(path)
    return name,actual,count,int(size),int(not existed)
lines=Path('backfill-'+day+'.txt').read_text().splitlines()
with ThreadPoolExecutor(2) as pool, open('verified-'+day+'.tsv.part','w') as f:
    w=csv.writer(f,delimiter='\t',lineterminator='\n')
    w.writerow(['filename','md5','rows','bytes','downloaded'])
    for row in pool.map(fetch,lines): w.writerow(row)
Path('verified-'+day+'.tsv.part').replace('verified-'+day+'.tsv')
