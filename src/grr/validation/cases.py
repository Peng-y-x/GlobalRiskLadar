"""Make descriptive traffic-only case packets. Do not imply early warning without scores."""
import argparse,json,csv
from pathlib import Path
from collections import defaultdict
from datetime import date
from grr.validation.core import dates,labels,DAY
from grr.validation.run import read,sha
def main():
 p=argparse.ArgumentParser();p.add_argument("--traffic",type=Path,required=True);p.add_argument("--output",type=Path,required=True)
 p.add_argument("--cases",type=Path,default=Path("configs/validation/cases-v1.json"));a=p.parse_args()
 import matplotlib
 matplotlib.use("Agg")
 import matplotlib.pyplot as plt
 import matplotlib.dates as mdates
 a.output.mkdir(parents=True,exist_ok=False)
 traffic=defaultdict(dict)
 for r in read(a.traffic):traffic[r['asset_id']][date.fromisoformat(r['day'])]=r['value']
 for c in json.loads(a.cases.read_text()):
    start=date.fromisoformat(c["start"]);end=date.fromisoformat(c["end_exclusive"])
    fig,axes=plt.subplots(len(c["assets"]),1,figsize=(10,2.8*len(c["assets"])+.8),squeeze=False)
    rows=[];summary=[]
    for aid,ax in zip(c["assets"],axes[:,0]):
      d,e=labels(traffic[aid],min(traffic[aid]) if traffic[aid] else start-30*DAY,end)
      e=[r for r in e if r["onset"]<c["end_exclusive"] and (not r["recovery"] or r["recovery"]>=c["start"])]
      d=[r for r in d if c["start"]<=r["day"]<c["end_exclusive"]]
      xs=[date.fromisoformat(r["day"]) for r in d]; ys=[traffic[aid].get(x) for x in xs]
      ax.plot(xs,ys,color="#263f72",label="Daily traffic",lw=1.4);ax.plot(xs,[r["q7"] for r in d],color="#c26a2b",label="7-day trailing mean",lw=1.5)
      for ep in e:
        if c["start"]<=ep["onset"]<c["end_exclusive"]:ax.axvline(date.fromisoformat(ep["onset"]),color="#a3313d",ls="--",label="Label onset")
      ax.set_title(aid,loc="left",fontsize=10);ax.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=4,maxticks=7));ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"));ax.set_ylabel("calls/day" if aid.startswith("port:") else "transits/day")
      ax.grid(alpha=.22);ax.legend(loc="upper right",fontsize=8)
      for r,v in zip(d,ys):rows.append(dict(asset_id=aid,traffic=v,score=None,threshold=None,**r))
      summary.append(dict(asset_id=aid,observed_days=sum(v is not None for v in ys),eligible_days=sum(r["eligible"] for r in d),episodes=e))
    fig.suptitle(c["name"]+" | Independent traffic labels",fontsize=14,fontweight="bold")
    fig.text(.02,.015,"IMF PortWatch / UN Global Platform | UTC | risk score and threshold unavailable",fontsize=9)
    fig.tight_layout(rect=[0,.04,1,.94]);fig.savefig(a.output/(c["id"]+".png"),dpi=150);plt.close(fig)
    with open(a.output/(c["id"]+".csv"),"w") as f:
      w=csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator="\n");w.writeheader();w.writerows(rows)
    (a.output/(c["id"]+".json")).write_text(json.dumps(dict(case=c,traffic_sha256=sha(a.traffic),mode="real traffic only",scores="not supplied",summary=summary),indent=2))
if __name__=="__main__":main()
