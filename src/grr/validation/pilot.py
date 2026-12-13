"""Download and audit the 25–26 March coverage sample using observed ArcGIS offset API."""
import argparse, json, datetime as dt
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from grr.validation.portwatch import request,LAYERS,digest,traffic_rows,write_jsonl
def main():
 p=argparse.ArgumentParser();p.add_argument("output",type=Path);a=p.parse_args();out=a.output;out.mkdir(parents=True,exist_ok=False)
 receipts=[];coverage=[];samples=[]
 def capture(layer,name,params=None):
    obj,raw,url=request(layer,params)
    (out/(name+".json")).write_bytes(raw)
    receipts.append(dict(name=name+".json",url=url,sha256=digest(raw)))
    return obj
 start=dt.date(2024,3,25);end=start+dt.timedelta(days=2)
 for kind,(layer,metric,reference) in LAYERS.items():
    meta=capture(layer,kind+"-metadata")
    for d in [start,start+dt.timedelta(days=1),end]:
      w=f"date >= TIMESTAMP '{d}' AND date < TIMESTAMP '{d+dt.timedelta(days=1)}'"
      # Both midnight fields are explicit, matching the source day boundary.
      w=f"date >= TIMESTAMP '{d} 00:00:00' AND date < TIMESTAMP '{d+dt.timedelta(days=1)} 00:00:00'"
      n=capture(layer,kind+"-count-"+str(d),{"where":w,"returnCountOnly":"true"})["count"]
      coverage.append(dict(day=str(d),kind=kind,expected=n))
    w=f"date >= TIMESTAMP '{start} 00:00:00' AND date < TIMESTAMP '{end} 00:00:00'"
    expected=sum(r["expected"] for r in coverage if r["kind"]==kind and r["day"]<str(end))
    ids=capture(layer,kind+"-ids",{"where":w,"returnIdsOnly":"true"})["objectIds"]
    if len(ids)!=expected or len(set(ids))!=expected:raise ValueError("ID count mismatch")
    limit=meta["maxRecordCount"]
    def get(offset):
      obj=capture(layer,kind+"-page-"+str(offset),{"where":w,"outFields":"*","resultOffset":offset,"resultRecordCount":limit})
      return obj["features"]
    with ThreadPoolExecutor(4) as ex: rows=[r for page in ex.map(get,range(0,expected,limit)) for r in page]
    oid=meta["objectIdField"]; actual=[r["attributes"][oid] for r in rows]
    norm=list(traffic_rows(rows,kind,metric,str(start),str(end)))
    if sorted(actual)!=sorted(ids):raise ValueError("page IDs disagree with frozen ID list")
    if capture(layer,kind+"-metadata-end").get("editingInfo")!=meta.get("editingInfo"):raise ValueError("revision changed")
    snap=digest(json.dumps(sorted(receipts,key=lambda x:x["name"]),sort_keys=True).encode())
    for r in norm:r["snapshot_id"]=snap
    write_jsonl(out/(kind+"_traffic.jsonl"),norm)
    for c in coverage:
      if c["kind"]==kind and c["day"]<str(end):
        c["retrieved"]=sum(r["day"]==c["day"] for r in norm)
        if c["retrieved"]!=c["expected"]:raise ValueError("day count mismatch")
    samples.append(norm[0])
 (out/"manifest.json").write_text(json.dumps(dict(mode="real",coverage=coverage,receipts=sorted(receipts,key=lambda x:x["name"]),samples=samples,attribution="IMF PortWatch / UN Global Platform",utc_start=str(start),utc_end_exclusive=str(end)),indent=2))
if __name__=="__main__":main()
