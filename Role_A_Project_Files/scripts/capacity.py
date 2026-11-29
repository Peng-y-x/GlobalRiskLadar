import csv,statistics
from collections import defaultdict
from pathlib import Path
data=defaultdict(list)
for r in csv.DictReader(open('historical.tsv'),delimiter='\t'):
    data[r['filename'].split('.')[1].lower()].append(r)
with open('capacity.tsv','w') as out:
    print('feed','n','min_raw_over_zip','median_raw_over_zip','max_raw_over_zip','min_parquet_over_zip','median_parquet_over_zip','max_parquet_over_zip','max_RSS_KiB','max_file_artifact_bytes',sep='\t',file=out)
    for feed,rows in sorted(data.items()):
        vals=[[int(r[key])/int(r['zip_bytes']) for r in rows] for key in ('raw_bytes','raw_parquet_bytes')]
        print(feed,len(rows),*[round(f(v),3) for v in vals for f in (min,statistics.median,max)],max(int(r['peak_worker_rss_KiB']) for r in rows),max(int(r['sample_artifact_bytes']) for r in rows),sep='\t',file=out)
