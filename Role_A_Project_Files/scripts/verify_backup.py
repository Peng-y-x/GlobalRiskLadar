import csv,json,hashlib,tarfile
from collections import Counter
from pathlib import Path
import pyarrow.parquet as pq
root=Path('export-backfill')
expected={}
for f in Path('.').glob('verified-*.tsv'):
    for row in csv.DictReader(f.open(),delimiter='\t'): expected[row['filename']]=int(row['rows'])
actual=Counter()
files={}
for log in sorted((root/'_delta_log').glob('[0-9]*.json')):
    for line in log.read_text().splitlines():
        action=json.loads(line)
        if 'remove' in action: files.pop(action['remove']['path'],None)
        if 'add' in action: files[action['add']['path']]=action['add']['size']
for rel,size in files.items():
    file=root/rel
    assert file.stat().st_size==size
    for batch in pq.ParquetFile(file).iter_batches(columns=['source_file'],batch_size=8192):
        actual.update(batch.column(0).to_pylist())
assert actual==expected
with tarfile.open('two-day-delta-backup.tar.gz','w:gz',compresslevel=1) as tar:
    for f in sorted(root.rglob('*')):
        if f.is_file() and not f.name.endswith('.crc'): tar.add(f,arcname=str(f.relative_to(root)))
with tarfile.open('two-day-delta-backup.tar.gz','r:gz') as tar:
    for entry in tar:
        with (root/entry.name).open('rb') as f:
            assert hashlib.file_digest(f,'sha256').digest()==hashlib.file_digest(tar.extractfile(entry),'sha256').digest()
print('BACKUP_OK source_zips',len(actual),'rows',sum(actual.values()),'active_parquet_files',len(files),'archive_bytes',Path('two-day-delta-backup.tar.gz').stat().st_size)
