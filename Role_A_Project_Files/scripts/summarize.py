import csv
from pathlib import Path
census=list(csv.DictReader(open('census.tsv'),delimiter='\t'))
print('Archive inventory, first available 15-minute slot through pilot cutoff')
for r in census:
    if r['group']=='total':
        print(r['source'],r['files'],'ZIPs',round(int(r['zip_bytes'])/2**30,2),'GiB',r['missing'],'missing slots')
print(Path('census-info.txt').read_text().strip())
print('Pilot sample rows')
for r in csv.DictReader(open('sample.tsv'),delimiter='\t'):
    print(r['filename'],r['rows'],r['zip_bytes'],r['raw_bytes'])
h=list(csv.DictReader(open('historical.tsv'),delimiter='\t'))
print('Historical samples:',len(h),'files;',sum(int(r['rows']) for r in h),'rows;',sum(int(r['zip_bytes']) for r in h),'compressed bytes;',sum(int(r['raw_parquet_bytes']) for r in h),'Parquet bytes (raw binary lines)')
for f,prefix in [('p05.log','P05_OK'),('recover.log','DELTA_RECOVERY_OK'),('lease-test.log','CLAIM_OK'),('lease-test.log','FENCE_OK'),('lease-test.log','LEDGER_RECOVERY_OK'),('discovery.log','DISCOVERY_REPLAY_OK'),('integrity.log','CORRUPT_ARCHIVE_REJECTED'),('kafka-pilot.log','KAFKA_PILOT_OK'),('backfill-first.log','BACKFILL_DAY_OK'),('backfill-first.log','CONTROLLED_STOP'),('backfill-resume.log','SKIP_COMMITTED'),('backfill-resume.log','BACKFILL_DAY_OK')]:
    if Path(f).exists():
        for line in Path(f).read_text(errors='replace').splitlines():
            if line.startswith(prefix): print(line)
