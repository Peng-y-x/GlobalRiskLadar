"""Freeze traffic for selected/descriptive asset IDs with bounded per-asset requests."""
import argparse,json,datetime as dt
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor,as_completed
from grr.validation.portwatch import LAYERS,request,digest,traffic_rows,write_jsonl
from grr.validation.core import dates
def main():
 p=argparse.ArgumentParser();p.add_argument("--ids",type=Path,required=True);p.add_argument("--output",type=Path,required=True)
 p.add_argument("--start",default="2019-01-01");p.add_argument("--end",default="2025-02-01")
 p.add_argument("--workers",type=int,default=8);a=p.parse_args()
 out=a.output;out.mkdir(parents=True,exist_ok=False);ids=json.loads(a.ids.read_text())
 if len(set(ids))!=len(ids):raise ValueError("duplicate asset IDs")
 results=[];failed=[]
 def download(aid):
    kind,pid=aid.split(":",1);layer,metric,_=LAYERS[kind]
    root=out/aid.replace(":","_");root.mkdir()
    receipts=[]
    def capture(name,params):
      obj,raw,url=request(layer,params)
      (root/(name+".json")).write_bytes(raw);receipts.append(dict(file=name+".json",sha256=digest(raw),url=url));return obj
    w=f"portid = '{pid}' AND date >= TIMESTAMP '{a.start} 00:00:00' AND date < TIMESTAMP '{a.end} 00:00:00'"
    n=capture("count",{"where":w,"returnCountOnly":"true"})["count"]
    srcids=capture("ids",{"where":w,"returnIdsOnly":"true"})["objectIds"]
    if len(srcids)!=n or len(set(srcids))!=n:raise ValueError("source ID mismatch")
    raw=[]
    for off in range(0,n,1000):
      x=capture(f"page-{off}",{"where":w,"outFields":"*","resultOffset":off,"resultRecordCount":1000})
      raw.extend(x["features"])
    if sorted(r["attributes"]["ObjectId"] for r in raw)!=sorted(srcids):raise ValueError("retrieved ID mismatch")
    rows=list(traffic_rows(raw,kind,metric,a.start,a.end))
    if any(r["asset_id"]!=aid for r in rows):raise ValueError("wrong asset")
    present={r["day"] for r in rows};missing=[str(d) for d in dates(dt.date.fromisoformat(a.start),dt.date.fromisoformat(a.end)) if str(d) not in present]
    m=dict(asset_id=aid,expected=n,retrieved=len(rows),nulls=sum(r["value"] is None for r in rows),
           zeros=sum(r["value"]==0 for r in rows),missing_dates=missing,receipts=receipts)
    snapshot=digest(json.dumps(m,sort_keys=True).encode())
    for r in rows:r["snapshot_id"]=snapshot
    write_jsonl(root/"traffic.jsonl",sorted(rows,key=lambda r:r["day"]))
    (root/"manifest.json").write_text(json.dumps(m,indent=2));return m
 # Revision guard covers every per-asset request, not just a single file.
 before={kind:request(layer)[0].get("editingInfo") for kind,(layer,_,_) in LAYERS.items()}
 with ThreadPoolExecutor(max_workers=max(1,min(a.workers,12))) as ex:
    fs={ex.submit(download,aid):aid for aid in ids}
    for f in as_completed(fs):
      try:
        r=f.result();results.append(r);print(r["asset_id"],r["retrieved"],"OK",flush=True)
      except Exception as e:
        failed.append(dict(asset=fs[f],error=str(e)));print(fs[f],"FAILED",str(e)[:120],flush=True)
 after={kind:request(layer)[0].get("editingInfo") for kind,(layer,_,_) in LAYERS.items()}
 complete=not failed and before==after
 manifest=dict(mode="real",start=a.start,end_exclusive=a.end,complete=complete,revision_before=before,revision_after=after,
   requested_assets=len(ids),retrieved_assets=len(results),rows=sum(r["retrieved"] for r in results),errors=failed,
   sources=sorted(results,key=lambda x:x["asset_id"]),attribution="IMF PortWatch / UN Global Platform")
 (out/"manifest.json").write_text(json.dumps(manifest,indent=2))
 if not complete:raise SystemExit("incomplete snapshot; no combined traffic published")
 with (out/"traffic.jsonl").open("w") as f:
    for aid in sorted(ids):f.write((out/aid.replace(":","_")/"traffic.jsonl").read_text())
if __name__=="__main__":main()
