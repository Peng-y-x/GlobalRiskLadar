"""Offline downstream runner on normalized inputs; produces independently frozen labels before scores."""
import argparse, json, hashlib, datetime as dt
from collections import defaultdict
from pathlib import Path
from grr.validation.core import *
from grr.validation.portwatch import write_jsonl
from grr.geo.mapping import mapping

def read(path):
    return [json.loads(x) for x in path.read_text().splitlines() if x.strip()]
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def dump(path,obj):path.write_text(json.dumps(obj,indent=2,sort_keys=True)+"\n")
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--assets",type=Path,required=True);p.add_argument("--traffic",type=Path,required=True)
    p.add_argument("--scores",type=Path);p.add_argument("--frozen-cohort",type=Path);p.add_argument("--config",type=Path,default=Path("configs/validation/person3-v1.json"))
    p.add_argument("--output",type=Path,required=True);p.add_argument("--mode",choices=["fixture","real"],required=True)
    args=p.parse_args(); cfg=json.loads(args.config.read_text());out=args.output;out.mkdir(parents=True,exist_ok=False)
    start=date.fromisoformat(cfg["evaluation_start"]);end=date.fromisoformat(cfg["evaluation_end_exclusive"])
    follow=date.fromisoformat(cfg["traffic_end_exclusive"])
    assets=read(args.assets);traffic=defaultdict(dict)
    for r in read(args.traffic):
        d=date.fromisoformat(r["day"]);t=traffic[r["asset_id"]]
        if d in t:raise ValueError("duplicate asset day; select one metric and snapshot")
        t[d]=r["value"]
    co=read(args.frozen_cohort) if args.frozen_cohort else cohort(assets,traffic,cfg["min_cohort_days"],cfg["top_ports"])
    if args.mode=="real" and not args.frozen_cohort:raise ValueError("real mode requires explicitly frozen cohort")
    write_jsonl(out/"cohort.jsonl",co); selected={r["asset_id"] for r in co if r["selected"]}
    daily=[];episodes=[];maps=[]
    for a in assets:
        aid=a["asset_id"]
        if aid not in selected: continue
        ds,es=labels(traffic[aid],min(traffic[aid]) if traffic[aid] else start-30*DAY,follow)
        daily.extend(dict(x,asset_id=aid) for x in ds)
        episodes.extend(dict(x,asset_id=aid) for x in es)
        maps.extend(mapping(a,cfg["h3_resolution"],cfg["radius_km"],cfg["decay_km"]))
    for name,rows in [("labels_daily",daily),("disruptions",episodes),("asset_cells",maps)]:
        write_jsonl(out/(name+".jsonl"),rows)
    manifest={"mode":args.mode,"input_hashes":{str(p):sha(p) for p in [args.config,args.assets,args.traffic]},
              "selected_assets":len(selected),"label_rows":len(daily),"disruption_rows":len(episodes),
              "evaluation_window":[start.isoformat(),end.isoformat()],"score_status":"not supplied"}
    if args.frozen_cohort:manifest["cohort_sha256"]=sha(args.frozen_cohort)
    dump(out/"label_manifest.json",manifest)
    if args.scores:
        # Contract: preselected as-published scores all share one geo version and daily grain.
        series=defaultdict(dict);versions=defaultdict(set)
        for r in read(args.scores):
            if r["grain"]!="daily":continue
            key=(r["variant"],date.fromisoformat(r["day"]))
            if r["geo_version"]!=f'h3-r{cfg["h3_resolution"]}-{cfg["radius_km"]}km-{cfg["decay_km"]}km-v1':
                raise ValueError("incompatible geo version")
            versions[r["variant"]].add((r["model_version"],r["vintage"]))
            if r["cell_id"] in series[key]:raise ValueError("duplicate score cell/day/variant")
            series[key][r["cell_id"]]=r
        if any(len(v)!=1 for v in versions.values()):raise ValueError("mixed model/vintage within variant")
        byasset=defaultdict(dict)
        for x in maps:byasset[x["asset_id"]][x["cell_id"]]=x["weight"]
        exposures=[]; alert_rows=[]; match_rows=[];candidate_rows=[];all_metrics=[];state_rows=[]
        hist_start=start-395*DAY
        valid_label=defaultdict(set)
        for r in daily:
            if r["eligible"]:valid_label[r["asset_id"]].add(date.fromisoformat(r["day"]))
        per_variant={}
        for variant in sorted(versions):
            per_variant[variant]={}
            for aid,weights in sorted(byasset.items()):
                hist={}; rows={}
                for d in dates(hist_start,end):
                    source=series.get((variant,d),{})
                    observed={c:r for c,r in source.items() if c in weights and r["eligible"] and r["score"] is not None}
                    x=exposure(weights,{c:r["score"] for c,r in observed.items()},cfg["minimum_cells"],cfg["minimum_weight_fraction"])
                    x["threshold"]=threshold(hist,d,cfg["threshold_min_days"]);hist[d]=x["score"]
                    stamps=[datetime.fromisoformat(r["source_available_at"].replace("Z","+00:00")) for r in observed.values()]
                    if any(t.tzinfo is None for t in stamps):raise ValueError("source availability must be timezone-aware UTC")
                    x["source_available_at"]=max(stamps).astimezone(timezone.utc).isoformat() if stamps else None
                    rows[d]=x
                    if d>=start-30*DAY:exposures.append(dict(x,day=d.isoformat(),asset_id=aid,variant=variant))
                _,al=alerts(rows,start-30*DAY,end)
                per_variant[variant][aid]=(rows,al)
        common_support=set.intersection(*[{(aid,d) for aid,(rows,_) in by.items() for d,x in rows.items()
          if x["score"] is not None and x["threshold"] is not None}
          for by in per_variant.values()]) if per_variant else set()
        common={(aid,d) for aid,d in common_support if start<=d<end and d in valid_label[aid]}
        write_jsonl(out/"common_eligible_days.jsonl",[dict(asset_id=a,day=d.isoformat()) for a,d in sorted(common)])
        for variant,by in per_variant.items():
            all_d=[];all_m=[];all_s=[]
            for aid,(rows,al) in by.items():
                # Require known score/threshold in full 30-day lead window and independent traffic eligibility.
                eligible=[x for x in episodes if x["asset_id"]==aid and not x.get("left_censored") and start<=date.fromisoformat(x["onset"])<end
                    and all(rows.get(d,{}).get("score") is not None and rows[d]["threshold"] is not None
                            for d in dates(date.fromisoformat(x["onset"])-31*DAY,date.fromisoformat(x["onset"])-DAY))]
                eval_alerts=[a for a in al if start<=date.fromisoformat(a["alert_available_at"][:10])<end]
                c,m,s=match(eligible,al,follow,valid_label[aid])
                evaluable_ids={x["episode_id"] for x in eval_alerts}
                s=[x for x in s if x["episode_id"] in evaluable_ids]

                for dest,rr in [(alert_rows,eval_alerts),(match_rows,m),(candidate_rows,c),(state_rows,s)]:
                    dest.extend(dict(x,asset_id=aid,variant=variant) for x in rr)
                all_d.extend(eligible);all_m.extend(m);all_s.extend(s)
            individual=sum(1 for aid,(rows,_) in by.items() for d,x in rows.items() if start<=d<end and x["score"] is not None and x["threshold"] is not None and d in valid_label[aid])
            for x in metrics(all_d,all_m,all_s,individual):
                all_metrics.append(dict(x,variant=variant,coverage_days=individual,common_eligible_days=len(common),comparison="individual; review pending"))
        # Paired view: same asset-day support and same eligible disruptions across all variants.
        for variant,by in per_variant.items():
            dd=[]; mm=[]; ss=[]; concurrent_count=0
            for aid,(rows,al) in by.items():
                eligible=[x for x in episodes if x["asset_id"]==aid and not x.get("left_censored")
                  and start<=date.fromisoformat(x["onset"])<end
                  and (aid,date.fromisoformat(x["onset"])) in common
                  and all((aid,d) in common_support for d in dates(date.fromisoformat(x["onset"])-31*DAY,date.fromisoformat(x["onset"])-DAY))]
                eligible_alerts=[a for a in al if (aid,date.fromisoformat(a["feature_day"])) in common_support]
                c,m,s=match(eligible,eligible_alerts,follow,valid_label[aid])
                eval_ids={a["episode_id"] for a in eligible_alerts if start<=date.fromisoformat(a["alert_available_at"][:10])<end
                          and (aid,date.fromisoformat(a["feature_day"])) in common}
                dd.extend(eligible);mm.extend(m);ss.extend(x for x in s if x["episode_id"] in eval_ids)
                concurrent_count+=len({x["onset"] for x in c if x["lead_days"]==0 and any(a["episode_id"]==x["episode_id"] and a["known_start"] for a in eligible_alerts)})
            for x in metrics(dd,mm,ss,len(common)):
                all_metrics.append(dict(x,variant=variant,coverage_days=len(common),common_eligible_days=len(common),comparison="paired_common_support; review pending"))
            all_metrics.append(dict(metric="concurrent_detection",variant=variant,numerator=concurrent_count,denominator=len(dd),
                estimate=concurrent_count/len(dd) if dd else None,comparison="paired_common_support; review pending"))
        for name,rows in [("exposure",exposures),("alerts",alert_rows),("matches",match_rows),("candidates",candidate_rows),("alert_match_states",state_rows),("evaluation",all_metrics)]:
            write_jsonl(out/(name+".jsonl"),rows)
        manifest.update(score_status="computed; review pending",score_hash=sha(args.scores),score_variants=sorted(versions))
    manifest["outputs"]={p.name:sha(p) for p in sorted(out.glob("*.jsonl"))}
    dump(out/"manifest.json",manifest)
if __name__=="__main__":main()
