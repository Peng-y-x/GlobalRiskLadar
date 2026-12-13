"""Versioned synthetic data only: sustained drop, one-day dip, missing day, eligible and suppressed score."""
from pathlib import Path
from datetime import date, timedelta
import argparse
from grr.validation.core import dates,DAY
from grr.validation.portwatch import write_jsonl
from grr.geo.mapping import mapping
def main():
    p=argparse.ArgumentParser();p.add_argument("output",type=Path);a=p.parse_args();a.output.mkdir(parents=True,exist_ok=False)
    assets=[dict(asset_id="fixture:port",kind="port",lat=39.2,lon=-76.5),dict(asset_id="fixture:choke",kind="chokepoint",lat=1,lon=179.95)]
    write_jsonl(a.output/"assets.jsonl",assets)
    rows=[]
    for asset in assets:
        for d in dates(date(2019,1,1),date(2025,2,1)):
            v=100
            if asset["kind"]=="port" and date(2024,3,25)<=d<date(2024,3,30):v=0
            if asset["kind"]=="chokepoint" and d==date(2024,3,25):v=0
            if d==date(2024,7,3):v=None
            rows.append(dict(asset_id=asset["asset_id"],day=d.isoformat(),value=v,metric="fixture_count",snapshot_id="fixture-v1"))
    write_jsonl(a.output/"traffic.jsonl",rows)
    score=[]
    for asset in assets:
        cells=mapping(asset)
        for d in dates(date(2022,11,1),date(2025,1,1)):
            for cell in cells:
                if asset["kind"]=="chokepoint" and cell!=cells[0]:continue
                value=95 if d==date(2024,3,15) else 20
                score.append(dict(cell_id=cell["cell_id"],day=d.isoformat(),score=value,eligible=True,grain="daily",
                    variant="fixture_core",geo_version=cell["geo_version"],model_version="fixture-v1",vintage="fixture",
                    source_available_at=d.isoformat()+"T23:59:00+00:00"))
    write_jsonl(a.output/"scores.jsonl",score)
if __name__=="__main__":main()
