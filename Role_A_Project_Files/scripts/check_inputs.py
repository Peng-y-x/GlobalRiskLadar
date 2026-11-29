from pathlib import Path
import gzip,re,shutil,tempfile
from pilot import fetch
pat=re.compile(rb'^(\d+) ([a-fA-F0-9]{32}) https?://data\.gdeltproject\.org/gdeltv2/(\d{14})\.(export\.csv|mentions\.csv|gkg\.csv)\.zip$',re.I)
with gzip.open('masterfilelist.txt.gz','rb') as z, open('census-exceptions.txt','wb') as out:
    for line in z:
        if not pat.fullmatch(line.strip()): out.write(line)
line=Path('lastupdate.txt').read_text().splitlines()[0]
name=line.split()[-1].rsplit('/',1)[-1]
with tempfile.TemporaryDirectory() as td:
    d=Path(td);target=d/name;shutil.copyfile(Path('sample')/name,target)
    with target.open('r+b') as f: first=f.read(1); f.seek(0); f.write(bytes([first[0]^1]))
    try: fetch(line,d)
    except ValueError as err: assert 'Integrity failure' in str(err)
    else: raise AssertionError('Accepted corrupt ZIP')
    assert not list(d.glob('*.tsv'))
print('CORRUPT_ARCHIVE_REJECTED same_size=yes staged_rows=0')
