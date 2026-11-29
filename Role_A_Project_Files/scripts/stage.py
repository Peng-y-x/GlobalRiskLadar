import base64,csv,json
from pathlib import Path
p=Path('stage')
p.mkdir(exist_ok=True)
for row in csv.DictReader(open('sample.tsv'), delimiter='\t'):
    name=row['filename']
    with (Path('sample')/(name[:-4]+'.tsv')).open('rb') as src, (p/(name+'.jsonl')).open('w') as out:
        for i,line in enumerate(src,1):
            print(json.dumps(dict(source_file=name,line_no=i,manifest_md5=row['md5'],raw_b64=base64.b64encode(line).decode('ascii'))),file=out)
