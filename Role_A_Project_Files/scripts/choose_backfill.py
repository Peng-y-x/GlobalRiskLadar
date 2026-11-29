import gzip,collections
from pathlib import Path
days=['20240325','20240326']
byday={d:[] for d in days}
with gzip.open('masterfilelist.txt.gz','rt') as f:
    for line in f:
        parts=line.split()
        if len(parts)!=3: continue
        name=parts[2].rsplit('/',1)[-1]
        if name[:8] in byday and name.lower().endswith(('.export.csv.zip','.mentions.csv.zip')):
            byday[name[:8]].append(line)
for day,lines in byday.items():
    assert len(lines)==192 and len({r.split()[2] for r in lines})==192
    Path('backfill-'+day+'.txt').write_text(''.join(sorted(lines,key=lambda r:r.split()[2])))
    print(day,len(lines),sum(int(r.split()[0]) for r in lines))
