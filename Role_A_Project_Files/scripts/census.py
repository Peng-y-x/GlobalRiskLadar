import csv,gzip,hashlib,re,statistics
from collections import defaultdict
from datetime import datetime,timedelta
from pathlib import Path
feeds=('events','mentions','gkg')
patterns={'export.csv':'events','mentions.csv':'mentions','gkg.csv':'gkg'}
win=[('validation','20200101','20250101'),('gkg_1','20211101','20220401'),('gkg_2','20230801','20240501'),('gkg_3','20240601','20241101')]
master=Path('masterfilelist.txt.gz')
cut=datetime.strptime(Path('lastupdate.txt').read_text().split('/')[-1][:14],'%Y%m%d%H%M%S')+timedelta(minutes=15)
cutstr=cut.strftime('%Y%m%d%H%M%S')
pattern=re.compile(rb'^(\d+) ([a-fA-F0-9]{32}) https?://data\.gdeltproject\.org/gdeltv2/(\d{14})\.(export\.csv|mentions\.csv|gkg\.csv)\.zip$', re.I)
data=defaultdict(lambda:[0,0])
seen=defaultdict(int)
ignored=dups=late=0
earliest=None
digest=hashlib.sha256()
with gzip.open(master,'rb') as f:
    for row in f:
        digest.update(row)
        m=pattern.fullmatch(row.strip())
        if not m:
            ignored+=1
            continue
        t=m[3].decode()
        if t>=cutstr:
            late+=1
            continue
        d=t[:8]
        src=patterns[m[4].decode().lower()]
        slot=int(t[8:10])*4+int(t[10:12])//15
        if int(t[10:12])%15 or t[-2:]!='00' or slot>=96:
            raise ValueError(t)
        k=(d,src)
        if seen[k] & (1<<slot):
            dups+=1
            continue
        seen[k] |= 1<<slot
        data[k][0]+=1
        data[k][1]+=int(m[1])
        earliest=min(earliest,t) if earliest else t
start=datetime.strptime(earliest,'%Y%m%d%H%M%S')
totals=defaultdict(lambda:[0,0,0])
day=start.replace(hour=0,minute=0)
daily=defaultdict(dict)
with open('manifest-gaps.tsv','w') as out:
    print('day','source','missing_utc_intervals',sep='\t',file=out)
    while day<cut:
        d=day.strftime('%Y%m%d')
        lo=int((max(start,day)-day).total_seconds()//900)
        hi=int((min(cut,day+timedelta(days=1))-day).total_seconds()//900)
        for src in feeds:
            n,b=data[(d,src)]
            miss=[f'{s//4:02}:{15*(s%4):02}' for s in range(lo,hi) if not seen[(d,src)] & (1<<s)]
            if miss:
                print(d,src,','.join(miss),sep='\t',file=out)
            for group in [('total','all'),('year',d[:4]),('month',d[:6])]+[('window',a) for a,beg,end in win if beg<=d<end]:
                vals=totals[group+(src,)]
                vals[0]+=n
                vals[1]+=b
                vals[2]+=hi-lo
        if all(data[(d,s)][0]==96 for s in feeds):
            for a,beg,end in win[1:]:
                if beg<=d<end:
                    daily[a][d]=sum(data[(d,s)][1] for s in feeds)
        day+=timedelta(days=1)
with open('census.tsv','w') as out:
    print('group','period','source','files','zip_bytes','expected','missing',sep='\t',file=out)
    for k,(n,b,expected) in sorted(totals.items()):
        print(*k,n,b,expected,expected-n,sep='\t',file=out)
selected={}
for window,values in daily.items():
    days=sorted(values,key=lambda d:(values[d],d))
    for label,percent in [('ordinary',0.5),('busy',0.95)]:
        d=days[round((len(days)-1)*percent)]
        selected[d+'120000']=window+'_'+label
with gzip.open(master,'rb') as f, open('historical-sample.txt','wb') as out:
    for row in f:
        m=pattern.fullmatch(row.strip())
        if m and m[3].decode() in selected:
            out.write(row)
with open('census-info.txt','w') as out:
    print('sha256_uncompressed',digest.hexdigest(),'first',earliest,'exclusive_cutoff',cutstr,'unmatched',ignored,'duplicate_slots',dups,'after_cutoff',late,file=out)
    print('Selection: complete days ranked by combined compressed bytes within each window, median and 95th percentile, 12:00 UTC release.',selected,file=out)
print(open('census-info.txt').read())
