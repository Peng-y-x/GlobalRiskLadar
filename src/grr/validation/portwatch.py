"""Bounded, fail-closed IMF PortWatch acquisition; raw evidence stays outside Git."""
import argparse, datetime as dt, hashlib, json, time, urllib.parse, urllib.request
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

BASE = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/"
LAYERS = {"port": ("Daily_Ports_Data", "portcalls", "PortWatch_ports_database"),
          "chokepoint": ("Daily_Chokepoints_Data", "n_total", "PortWatch_chokepoints_database")}
def digest(x):
    return hashlib.sha256(x).hexdigest()
def request(layer, params=None):
    url=BASE+layer+"/FeatureServer/0"+("/query" if params is not None else "")+"?"+urllib.parse.urlencode({"f":"json",**(params or {})})
    for attempt in range(3):
        try:
            raw=urllib.request.urlopen(url,timeout=35).read()
            obj=json.loads(raw)
            if "error" in obj: raise ValueError(obj["error"])
            return obj,raw,url
        except (OSError,ValueError) as e:
            if attempt==2: raise RuntimeError(f"{url}: {e}") from e
            time.sleep(2**attempt)
def snapshot(layer, where, folder, fields="*", geometry=False):
    folder.mkdir(parents=True,exist_ok=False)
    receipts=[]
    def fetch(name, params=None):
        obj,raw,url=request(layer,params)
        (folder/(name+".json")).write_bytes(raw)
        receipts.append({"file":name+".json","url":url,"sha256":digest(raw)})
        return obj
    meta=fetch("metadata")
    oid=meta["objectIdField"]
    count=fetch("count",{"where":where,"returnCountOnly":"true"})["count"]
    ids=fetch("ids",{"where":where,"returnIdsOnly":"true"})["objectIds"] or []
    if len(ids)!=count or len(set(ids))!=count: raise ValueError("count/ID mismatch")
    ids=sorted(ids)
    limit=min(500,meta["maxRecordCount"])
    fields="*" if fields=="*" else ",".join(dict.fromkeys([oid,*fields.split(",")]))
    def page(item):
        i,chunk=item
        obj=fetch(f"page-{i:06}",{"objectIds":",".join(map(str,chunk)),"outFields":fields,
                                  "returnGeometry":str(geometry).lower(),"outSR":4326})
        rows=obj["features"]
        if obj.get("exceededTransferLimit") or sorted(r["attributes"][oid] for r in rows)!=chunk:
            raise ValueError(f"truncated/mismatched page {i}")
        return rows
    jobs=list(enumerate(ids[i:i+limit] for i in range(0,len(ids),limit)))
    try:
        with ThreadPoolExecutor(max_workers=4) as ex:
            rows=[row for result in ex.map(page,jobs) for row in result]
    except RuntimeError:
        # Some gateways reject long object-ID URLs. Verify paginated output against frozen IDs.
        def offset_page(offset):
            obj=fetch(f"offset-{offset:08}",{"where":where,"outFields":"*","resultOffset":offset,
                     "resultRecordCount":meta["maxRecordCount"],"orderByFields":oid,"returnGeometry":str(geometry).lower(),"outSR":4326})
            return obj["features"]
        with ThreadPoolExecutor(max_workers=4) as ex:
            rows=[row for page_rows in ex.map(offset_page,range(0,count,meta["maxRecordCount"])) for row in page_rows]
        if sorted(r["attributes"][oid] for r in rows)!=ids: raise ValueError("offset page ID mismatch")
    end=fetch("metadata-end")
    ids_end=fetch("ids-end",{"where":where,"returnIdsOnly":"true"})["objectIds"] or []
    if sorted(ids_end)!=ids or end.get("editingInfo")!=meta.get("editingInfo"):
        raise ValueError("source revised during download")
    manifest={"layer":layer,"where":where,"count":count,"retrieved":len(rows),"retrieved_at":dt.datetime.now(dt.timezone.utc).isoformat(),
              "revision":meta.get("editingInfo"),"receipts":sorted(receipts,key=lambda r:r["file"]),
              "attribution":"IMF PortWatch / UN Global Platform"}
    (folder/"manifest.json").write_text(json.dumps(manifest,indent=2))
    return rows,manifest
def traffic_rows(rows,kind,metric,start,end):
    seen=set()
    for row in rows:
        a=row["attributes"]
        day=(dt.date.fromisoformat(a["date"][:10]).isoformat() if isinstance(a["date"],str) else dt.datetime.fromtimestamp(a["date"]/1000,dt.timezone.utc).date().isoformat())
        key=(kind+":"+str(a["portid"]).lower(),day,metric)
        if not start<=day<end or key in seen: raise ValueError(f"invalid or duplicate traffic key {key}")
        seen.add(key)
        v=a[metric]
        if v is not None and (not isinstance(v,(int,float)) or v<0): raise ValueError(key)
        yield dict(asset_id=key[0],day=day,metric=metric,unit="calls/day" if kind=="port" else "transits/day",
                   value=v,quality="reported" if v is not None else "provider_null")
def write_jsonl(path,rows):
    with open(path,"w") as f:
        for row in rows: f.write(json.dumps(row,sort_keys=True)+"\n")
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--start",required=True);p.add_argument("--end",required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--assets",type=Path,help="optional JSON list of namespaced asset IDs")
    p.add_argument("--traffic-only",action="store_true")
    args=p.parse_args(); start,end=args.start,args.end
    assert dt.date.fromisoformat(start)<dt.date.fromisoformat(end)
    args.output.mkdir(parents=True,exist_ok=False)
    assets=json.loads(args.assets.read_text()) if args.assets else None
    manifests=[]
    for kind,(layer,metric,reference) in LAYERS.items():
        where=f"date >= TIMESTAMP '{start} 00:00:00' AND date < TIMESTAMP '{end} 00:00:00'"
        if assets is not None:
            keys=[x.split(":",1)[1] for x in assets if x.startswith(kind+":")]
            if not keys: continue
            where+=" AND portid IN ("+",".join("'"+x.replace("'","''")+"'" for x in keys)+")"
        rows,m=snapshot(layer,where,args.output/kind,fields="portid,date,"+metric)
        norm=list(traffic_rows(rows,kind,metric,start,end))
        for r in norm:r["snapshot_id"]=digest(json.dumps(m,sort_keys=True).encode())
        write_jsonl(args.output/(kind+"_traffic.jsonl"),norm)
        manifests.append(m)
        if not args.traffic_only:
            refs,m=snapshot(reference,"1=1",args.output/(kind+"_assets"),geometry=True)
            normalized=[]
            for r in refs:
                a=r["attributes"];g=r.get("geometry") or {}
                normalized.append({"asset_id":kind+":"+str(a["portid"]).lower(),"provider_id":a["portid"],
                  "name":a.get("portname"),"kind":kind,"country":a.get("ISO3") or a.get("country"),
                  "lon":g.get("x"),"lat":g.get("y"),"snapshot_id":digest(json.dumps(m,sort_keys=True).encode())})
            if len({r["asset_id"] for r in normalized})!=len(normalized):raise ValueError("duplicate reference IDs")
            write_jsonl(args.output/(kind+"_assets.jsonl"),normalized)
            manifests.append(m)
    (args.output/"manifest.json").write_text(json.dumps({"start":start,"end_exclusive":end,"sources":manifests},indent=2))
if __name__=="__main__":main()
