"""Capture one real current release for a bounded test. No long-running poller is installed."""
import json
import sys
import tempfile
import urllib.request
import zipfile
from datetime import timedelta
from pathlib import Path

from bronze import sources, utcnow
from producer import discover, instant, parser


if __name__=="__main__":
    wd=Path(sys.argv[1])
    with urllib.request.urlopen("https://data.gdeltproject.org/gdeltv2/lastupdate.txt",timeout=45) as response:
        (wd/"live-lastupdate.txt").write_bytes(response.read(1024*1024))
    first=max(instant(s["available_utc"]) for s in sources(wd/"live-lastupdate.txt"))
    end=first+timedelta(minutes=15)
    a=parser().parse_args(["live","--start",first.isoformat(),"--end",end.isoformat(),"--broker","fixture",
          "--topic-prefix","grr-live-test","--release","live-"+first.strftime("%Y%m%d%H%M"),"--run-id","one-live-release",
          "--state",str(wd/"probe.sqlite"),"--manifest",str(wd/"live-frozen.txt"),"--archives",str(wd/"live-archives")])
    discover(a)
    entries=[s for s in sources(a.manifest) if s["feed"] in a.feeds]
    if len(entries)!=2 or sum(s["zip_bytes"] for s in entries)>16*1024**2:
        raise ValueError("Incomplete release or oversized bounded probe")
    from pilot import fetch
    rows={}
    for src in entries:
        item=fetch(f"{src['zip_bytes']} {src['manifest_md5']} {src['canonical_url']}",a.archives)
        rows[src["feed"]]=item[4]
    with zipfile.ZipFile(wd/"live-drill.zip","w") as z:
        z.write(a.manifest,"manifest.txt")
        for src in entries: z.write(a.archives/src["filename"],src["filename"])
        z.writestr("bounds.json",json.dumps(dict(start=a.start,end=a.end,rows=rows)))
    result=dict(fetched_at=utcnow(),start=a.start,end=a.end,feeds=rows,
                live_scope=["events","mentions"],gkg_scope="case windows only")
    (wd/"live-discovery.json").write_text(json.dumps(result,indent=2)+"\n")
    print("LIVE_DISCOVERY_OK",json.dumps(result))
