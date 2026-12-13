"""Freeze 2021 provider aggregates and reference geometry before looking at any risk outcomes."""
import argparse,json
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from grr.validation.portwatch import request,LAYERS,digest,write_jsonl
from grr.geo.mapping import mapping
def main():
 p=argparse.ArgumentParser();p.add_argument("output",type=Path);a=p.parse_args();out=a.output;out.mkdir(parents=True,exist_ok=False)
 receipts=[];assets=[];cohort=[]
 def capture(layer,name,params=None):
    # Keep source query parameters explicit.
    obj,raw,url=request(layer,params)
    (out/(name+".json")).write_bytes(raw);receipts.append(dict(file=name+".json",sha256=digest(raw),url=url));return obj
 for kind,(layer,metric,ref) in LAYERS.items():
    meta=capture(ref,kind+"-ref-meta"); tm=capture(layer,kind+"-traffic-meta")
    count=capture(ref,kind+"-ref-count",{"where":"1=1","returnCountOnly":"true"})["count"]
    limit=1000
    def reference_page(offset):
      return capture(ref,f"{kind}-ref-{offset}",{"where":"1=1","outFields":"*","returnGeometry":"true","outSR":4326,"resultOffset":offset,"resultRecordCount":limit})["features"]
    w="date >= TIMESTAMP '2021-01-01 00:00:00' AND date < TIMESTAMP '2022-01-01 00:00:00'"
    stats=json.dumps([{"statisticType":"count","onStatisticField":metric,"outStatisticFieldName":"valid_days"},
                     {"statisticType":"avg","onStatisticField":metric,"outStatisticFieldName":"mean_2021"}],separators=(",",":"))
    def agg_page(offset):
      return capture(layer,f"{kind}-agg-{offset}",{"where":w,"outStatistics":stats,"groupByFieldsForStatistics":"portid",
                                          "orderByFields":"portid","resultOffset":offset,"resultRecordCount":limit})["features"]
    with ThreadPoolExecutor(4) as ex:
      refs=[x for page in ex.map(reference_page,range(0,count,limit)) for x in page]
      aggs=[x for page in ex.map(agg_page,range(0,count,limit)) for x in page]
    def key(a):return kind+":"+a["portid"].lower()
    lookup={key(x["attributes"]):x["attributes"] for x in aggs}
    if len(refs)!=count or len({key(x["attributes"]) for x in refs})!=count:raise ValueError("reference page count/duplicate mismatch")
    if len(lookup)!=len(aggs):raise ValueError("duplicate aggregate key")
    for rr in refs:
      x=rr["attributes"];g=rr["geometry"];aid=key(x);v=lookup.get(aid,{})
      lon,lat=g["x"],g["y"]
      valid=v.get("valid_days",0);avg=v.get("mean_2021")
      if not 0<=valid<=365:raise ValueError("invalid days")
      ok=valid>=330 and avg is not None and -180<=lon<=180 and -90<=lat<=90
      assets.append(dict(asset_id=aid,provider_id=x["portid"],kind=kind,name=x["portname"],country=x.get("ISO3"),lat=lat,lon=lon))
      cohort.append(dict(asset_id=aid,kind=kind,valid_days=valid,mean_2021=avg,eligible=ok,
                         selected=ok and kind=="chokepoint",reason="eligible" if ok else "insufficient_days_or_geometry"))
    unmapped=set(lookup)-{x["asset_id"] for x in assets}
    if unmapped:raise ValueError("aggregate keys missing reference: "+str(sorted(unmapped)[:10]))
    if capture(ref,kind+"-ref-meta-end").get("editingInfo")!=meta.get("editingInfo") or capture(layer,kind+"-traffic-meta-end").get("editingInfo")!=tm.get("editingInfo"):raise ValueError("source revision changed")
 ports=sorted([x for x in cohort if x["kind"]=="port" and x["eligible"]],key=lambda x:(-x["mean_2021"],x["asset_id"]))
 for i,x in enumerate(ports,1):x.update(rank=i,selected=i<=20,reason="selected" if i<=20 else "outside_top_ports")
 chosen={x["asset_id"] for x in cohort if x["selected"]}
 write_jsonl(out/"assets.jsonl",sorted(assets,key=lambda x:x["asset_id"]))
 write_jsonl(out/"cohort.jsonl",sorted(cohort,key=lambda x:x["asset_id"]))
 (out/"selected_ids.json").write_text(json.dumps(sorted(chosen),indent=2))
 write_jsonl(out/"asset_cells.jsonl",[c for a in assets if a["asset_id"] in chosen for c in mapping(a)])
 (out/"manifest.json").write_text(json.dumps(dict(mode="real aggregates; provisional cohort pending P02 and raw crosscheck",selected=len(chosen),asset_count=len(assets),receipts=sorted(receipts,key=lambda x:x["file"]),cohort_sha256=digest((out/"cohort.jsonl").read_bytes()),attribution="IMF PortWatch / UN Global Platform"),indent=2))
if __name__=="__main__":main()
