"""Pure deterministic reference methods. Traffic labels have no risk-score input."""
from datetime import date, datetime, timedelta, timezone, time
from statistics import median, mean, quantiles
from math import ceil, isfinite
DAY=timedelta(days=1)
def dates(start,end):
    while start<end:
        yield start
        start+=DAY
def prior_year(d):
    try:return d.replace(year=d.year-1)
    except ValueError:return d.replace(year=d.year-1,day=28)
def labels(traffic,start,end):
    """Map date -> nonnegative traffic or None; absent days treated as unknown."""
    daily=[];episodes=[];qual=[];recovery=0;active=None;previous=None;qual_start_known=False
    for d in dates(start,end):
        q=[traffic.get(d-i*DAY) for i in range(7)]
        b=[traffic.get(d-i*DAY) for i in range(1,91)]
        y=[traffic.get(prior_year(d-i*DAY)) for i in range(7)]
        valid=all(v is not None and isfinite(v) and v>=0 for v in q+b+y)
        q7=mean(q) if all(v is not None for v in q) else None
        b90=median(b) if all(v is not None for v in b) else None
        yoy7=mean(y) if all(v is not None for v in y) else None
        eligible=valid and b90>0 and yoy7>0
        hit=(q7<.7*b90 and q7<yoy7) if eligible else None
        daily.append(dict(day=d.isoformat(),q7=q7,b90=b90,yoy7=yoy7,qualifying=hit,eligible=eligible,
                          reason=None if eligible else "missing_inputs_or_nonpositive_reference"))
        if hit is True:
            recovery=0
            if not qual:qual_start_known=previous is False
            qual.append(d)
            if active is None and len(qual)==3:
                active=dict(onset=qual[0].isoformat(),confirmation=d.isoformat(),recovery=None,
                            decline=1-daily[-3]["q7"]/daily[-3]["b90"],right_censored=True,left_censored=not qual_start_known)
                episodes.append(active)
        else:
            qual=[]
            recovery=recovery+1 if hit is False else 0
            if active is not None and recovery==7:
                active.update(recovery=(d-6*DAY).isoformat(),end_confirmed=d.isoformat(),right_censored=False)
                active=None
        previous=hit
    return daily,episodes
def cohort(assets,traffic,minimum=330,top_ports=20):
    result=[]
    for a in assets:
        aid=a["asset_id"];vals=[v for d,v in traffic.get(aid,{}).items() if d.year==2021 and v is not None]
        coord=a.get("lat") is not None and a.get("lon") is not None and -90<=a["lat"]<=90 and -180<=a["lon"]<=180
        eligible=coord and len(vals)>=minimum
        result.append(dict(asset_id=aid,kind=a["kind"],valid_days=len(vals),mean_2021=mean(vals) if vals else None,
                           eligible=eligible,selected=eligible and a["kind"]=="chokepoint",
                           reason="eligible" if eligible else ("invalid_coordinates" if not coord else "insufficient_2021_days")))
    ports=sorted((r for r in result if r["eligible"] and r["kind"]=="port"),key=lambda r:(-r["mean_2021"],r["asset_id"]))
    for i,r in enumerate(ports,1):r.update(rank=i,selected=i<=top_ports,reason="selected" if i<=top_ports else "outside_top_ports")
    return sorted(result,key=lambda r:r["asset_id"])
def exposure(weights,scores,min_cells=2,min_fraction=.2):
    """Weights and scores are cell -> numeric or None; caller filters release/variant/grain."""
    if any(w<=0 or not isfinite(w) for w in weights.values()):raise ValueError("invalid weight")
    observed=[(c,w,scores[c]) for c,w in weights.items() if scores.get(c) is not None and isfinite(scores[c])]
    total=sum(weights.values());obs=sum(w for _,w,_ in observed);frac=obs/total if total else 0
    ok=len(observed)>=min_cells and frac>=min_fraction
    return dict(score=sum(w*s for _,w,s in observed)/obs if ok else None,eligible=ok,
                mapped_weight=total,observed_weight=obs,coverage=frac,observed_cells=len(observed),
                mapped_cells=len(weights),reason=None if ok else "insufficient_support",
                contributors=sorted([dict(cell_id=c,weighted_score=w*s) for c,w,s in observed],key=lambda x:-x["weighted_score"])[:5])
def threshold(history,d,minimum=300):
    values=sorted(v for day,v in history.items() if d-365*DAY<=day<d and v is not None)
    return values[ceil(.98*len(values))-1] if len(values)>=minimum else None
def alerts(rows,start,end):
    """Daily dict: date -> score, threshold, optional source_available_at ISO UTC."""
    out=[];status=[];active=None;non=0;previous=None
    for d in dates(start,end):
        r=rows.get(d,{})
        valid=r.get("score") is not None and r.get("threshold") is not None
        crossing=r["score"]>r["threshold"] if valid else None
        status.append(dict(day=d.isoformat(),crossing=crossing,eligible=valid))
        if crossing:
            non=0
            if active is None:
                when=datetime.combine(d+DAY,time(0,15),timezone.utc)
                src=r.get("source_available_at")
                if src:
                    ts=datetime.fromisoformat(src.replace("Z","+00:00"))
                    if ts.tzinfo is None:raise ValueError("UTC timestamp required")
                    when=max(when,ts.astimezone(timezone.utc))
                active=dict(episode_id=f"alert-{d}",feature_day=d.isoformat(),alert_available_at=when.isoformat(),
                            known_start=previous is False,closed=None)
                out.append(active)
        elif crossing is False:
            non+=1
            if active is not None and non>=2:
                active["closed"]=d.isoformat();active=None
        else:
            non=0
        previous=crossing
    return status,out
def match(disruptions,episodes,followup_end,eligible_days):
    """Per asset; followup_end exclusive, eligible_days is set of observed traffic dates."""
    candidates=[];matches=[];used=set()
    ordered=sorted(episodes,key=lambda r:(r["alert_available_at"],r["episode_id"]))
    for x in sorted(disruptions,key=lambda x:x["onset"]):
        onset=date.fromisoformat(x["onset"])
        options=[]
        for a in ordered:
            avail=datetime.fromisoformat(a["alert_available_at"]).date()
            lead=(onset-avail).days
            if 0<=lead<=30:
                candidates.append(dict(onset=x["onset"],episode_id=a["episode_id"],lead_days=lead,
                                       eligible=a["known_start"] and lead>0))
                if a["known_start"] and lead>0 and a["episode_id"] not in used:options.append((a,lead))
        if options:
            a,lead=options[0];used.add(a["episode_id"])
            matches.append(dict(onset=x["onset"],episode_id=a["episode_id"],lead_days=lead))
    states=[]
    for a in ordered:
        avail=datetime.fromisoformat(a["alert_available_at"]).date()
        full=avail+30*DAY<followup_end and all(d in eligible_days for d in dates(avail+DAY,avail+31*DAY))
        state="matched" if a["episode_id"] in used else ("unmatched_evaluable" if full and a["known_start"] else "censored_or_unknown")
        states.append(dict(episode_id=a["episode_id"],state=state))
    return candidates,matches,states
def metrics(disruptions,matches,states,eligible_asset_days):
    n=len(disruptions);m=len(matches);ev=[s for s in states if s["state"]!="censored_or_unknown"]
    false=sum(s["state"]=="unmatched_evaluable" for s in ev)
    lead=[r["lead_days"] for r in matches]
    quartiles=quantiles(lead,n=4,method="inclusive") if len(lead)>1 else ([lead[0]]*3 if lead else [None]*3)
    def row(name,num,den):return dict(metric=name,numerator=num,denominator=den,estimate=num/den if den else None)
    return [row("disruption_recall",m,n),row("unmatched_alert_fraction",false,len(ev)),
            dict(metric="median_lead_days",numerator=None,denominator=len(lead),estimate=median(lead) if lead else None, q1=quartiles[0],q3=quartiles[2]),
            row("episodes_per_eligible_asset_year",len(ev),eligible_asset_days/365.25)]
