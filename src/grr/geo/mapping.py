"""Exact radius search over H3 cell centers, with latitude pruning (no hop assumption)."""
import bisect, functools, math
def distance(lat,lon,other_lat,other_lon):
    a,b=map(math.radians,(lat,other_lat))
    dlat=b-a;dlon=math.radians(other_lon-lon)
    h=math.sin(dlat/2)**2+math.cos(a)*math.cos(b)*math.sin(dlon/2)**2
    return 6371.0088*2*math.asin(min(1,math.sqrt(h)))
@functools.lru_cache(maxsize=2)
def centers(res):
    import h3
    rows=sorted((lat,lon,cell) for root in h3.get_res0_cells()
        for cell in h3.cell_to_children(root,res) for lat,lon in [h3.cell_to_latlng(cell)])
    return [r[0] for r in rows],rows
def mapping(asset,res=4,radius=150,decay=50,brute=False):
    lat,lon=asset["lat"],asset["lon"]
    if not (-90<=lat<=90 and -180<=lon<=180):raise ValueError("invalid WGS84 coordinate")
    if radius<0 or decay<=0:raise ValueError("invalid radius/decay")
    lats,rows=centers(res)
    bound=math.degrees(radius/6371.0088)+1e-10
    candidates=rows if brute else rows[bisect.bisect_left(lats,lat-bound):bisect.bisect_right(lats,lat+bound)]
    return sorted([dict(asset_id=asset["asset_id"],cell_id=cell,distance_km=d,weight=math.exp(-d/decay),
                       geo_version=f"h3-r{res}-{radius}km-{decay}km-v1")
      for a,b,cell in candidates for d in [distance(lat,lon,a,b)] if d<=radius],key=lambda r:r["cell_id"])
