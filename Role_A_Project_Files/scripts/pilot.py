import csv, hashlib, re, subprocess, sys, time, zipfile
from pathlib import Path
from tempfile import TemporaryDirectory

def fetch(line, folder):
    size, md5, url = line.split()
    match = re.fullmatch(r'https?://data\.gdeltproject\.org/gdeltv2/(\d{14}\.(export\.CSV|mentions\.CSV|gkg\.csv)\.zip)', url, re.I)
    if not match or not re.fullmatch('[a-fA-F0-9]{32}', md5):
        raise ValueError(line)
    filename = match[1]
    folder.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    target = folder / filename
    with TemporaryDirectory(dir=folder) as tmp:
        archive = target if target.exists() else Path(tmp) / 'archive'
        if not target.exists():
            subprocess.run(['curl','-fsSL','--retry','2','--max-time','90','https'+url[url.index(':'):],'-o',str(archive)],check=True)
        if archive.stat().st_size != int(size) or hashlib.file_digest(archive.open('rb'),'md5').hexdigest().lower()!=md5.lower():
            raise ValueError(f'Integrity failure: {filename}')
        with zipfile.ZipFile(archive) as z:
            members = z.infolist()
            if len(members)!=1 or members[0].is_dir() or members[0].file_size > 512*1024**2:
                raise ValueError('Unexpected archive shape')
            rows = 0
            raw = Path(tmp) / 'raw'
            with z.open(members[0]) as f, raw.open('wb') as out:
                for row in f:
                    out.write(row)
                    rows += 1
            if not rows or raw.stat().st_size != members[0].file_size:
                raise ValueError('Empty or incomplete CSV')
            raw.replace(folder / (filename[:-4]+'.tsv'))
        if archive != target:
            archive.replace(target)
    return filename, int(size), md5, members[0].file_size, rows, round(time.monotonic()-start,3)

if __name__ == '__main__':
    manifest, folder, result = sys.argv[1:]
    with open(result+'.part','w') as f:
        w=csv.writer(f,delimiter='\t',lineterminator='\n')
        w.writerow(['filename','zip_bytes','md5','raw_bytes','rows','download_verify_seconds'])
        for line in Path(manifest).read_text().splitlines():
            w.writerow(fetch(line,Path(folder)))
    Path(result+'.part').replace(result)
