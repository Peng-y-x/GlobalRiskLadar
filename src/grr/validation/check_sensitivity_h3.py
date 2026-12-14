"""Run separately under each pinned H3 version, using authorized frozen mappings."""
import argparse,gzip,json
from pathlib import Path
import h3
from grr.geo.mapping import mapping

def main():
    p=argparse.ArgumentParser()
    for name in ('assets','mappings','scores','output'):p.add_argument('--'+name,type=Path,required=True)
    a=p.parse_args()
    with a.assets.open() as f:assets={r['asset_id']:r for r in map(json.loads,f)}
    with a.mappings.open() as f:original=list(map(json.loads,f))
    ids=sorted({r['asset_id'] for r in original})
    pairs=[r for aid in ids for r in mapping(assets[aid],res=4,radius=150,decay=50)]
    with gzip.open(a.scores,'rt') as f:scores={json.loads(l)['region_id'] for l in f}
    assert all(h3.is_valid_cell(x) and h3.get_resolution(x)==4 for x in scores)
    allids={r['cell_id'] for r in original}|scores
    keys=lambda rr:{(r['asset_id'],r['cell_id']):r for r in rr}
    orig,new=keys(original),keys(pairs);common=set(orig)&set(new)
    out=dict(runtime=h3.versions(),assets=len(ids),mapped_pairs=len(pairs),original_pairs=len(original),missing_pairs=len(set(orig)-set(new)),added_pairs=len(set(new)-set(orig)),max_distance_delta=max(abs(orig[k]['distance_km']-new[k]['distance_km']) for k in common),max_weight_delta=max(abs(orig[k]['weight']-new[k]['weight']) for k in common),unique_score_cells=len(scores),all_score_ids_valid_r4=True,roundtrip_count=sum(h3.latlng_to_cell(*h3.cell_to_latlng(c),4)==c for c in allids),roundtrip_total=len(allids),original_pair_keys_match=set(orig)==set(new))
    out['centroid_ids']={aid:h3.latlng_to_cell(assets[aid]['lat'],assets[aid]['lon'],4) for aid in ids}
    out['fixtures']=[]
    for name,lat,lon in [('san_francisco',37.775,-122.418),('antimeridian_pos',0,180),('antimeridian_neg',0,-180),('north_pole',90,0),('south_pole',-90,0),('zero',0,0),('singapore',1.264,103.82)]:
        canonlon=0 if abs(lat)==90 else -180 if lon==180 else lon
        out['fixtures'].append(dict(name=name,lat=lat,lon=lon,cell=h3.latlng_to_cell(lat,canonlon,4)))
    a.output.write_text(json.dumps(out,indent=2)+'\n')
if __name__=='__main__':main()
