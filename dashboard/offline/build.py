"""Run from repository root, outside version control for private data."""
from pathlib import Path
import hashlib,zipfile,sys
out=Path(sys.argv[1]).resolve()
files={str(p):p for pattern in ('dashboard/*.py','dashboard/style.css','dashboard/world_land.svg','dashboard/populated_places.tsv','dashboard/country_names.json','dashboard/run.sh',
  'src/grr/**/*.py','requirements-dashboard.txt','requirements-geo.txt','reports/person3/cohort/*.jsonl',
  'reports/person3/retrospective-evaluation/manifest.json','reports/person3/retrospective-evaluation/summary.json','benchmarks/D06.md','benchmarks/D07.md',
  'benchmarks/evidence/d06/*','benchmarks/evidence/d07/results.json') for p in Path('.').glob(pattern)}
for name in ('grr-march25-scores.tar.gz','GRR_Person3_Core_Retrospective_Dashboard_Handoff.zip'):
    files['inputs/'+name]=Path.home()/'Downloads'/name
sensitivity = Path.home()/'Downloads/GRR_Person3_Calibration_300_to_60_Dashboard_Handoff.zip'
if sensitivity.is_file():
    files['inputs/'+sensitivity.name] = sensitivity
for name in ('demo.sh','rehearse.py','DEMO.md'):
    files[name]=Path(__file__).parent/name
sums=[]
with zipfile.ZipFile(out,'x',compression=zipfile.ZIP_DEFLATED) as z:
    for name,p in sorted(files.items()):
        b=p.read_bytes()
        sums.append(hashlib.sha256(b).hexdigest()+'  '+name)
        z.writestr('GRR-demo/'+name,b)
    z.writestr('GRR-demo/SHA256SUMS','\n'.join(sums)+'\n')
print(out,hashlib.sha256(out.read_bytes()).hexdigest())
