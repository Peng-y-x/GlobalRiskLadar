"""Immutable B11 private JSON reference vintages and verified diff manifest."""
import json
from pathlib import Path
import re
import hashlib

from .as_of import digest
from .intraday_store import atomic_record


def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def publish(root,release_id,vintage,calculation,observations,*,parent=None,plan=None,differences=()):
    if not re.fullmatch('[A-Za-z0-9][A-Za-z0-9_.-]{0,100}',release_id) or '..' in release_id or vintage not in ('as_published','restated'):raise ValueError('Invalid private release identity')
    if vintage=='restated':
        if parent is None or plan is None:raise ValueError('Restatement requires original release and plan')
        if any(c['original_release_id']!=parent['manifest']['release_id'] for c in plan['changes']):raise ValueError('Repair original release identity differs from parent')
    elif parent is not None or plan is not None:raise ValueError('Original vintage cannot have a repair parent/plan')
    folder=Path(root)/release_id;folder.mkdir(parents=True,exist_ok=False)
    rows=[dict(region_kind=k,region_id=r,day=d,stage=s,value=v) for (k,r,d,s),v in sorted(calculation['cells'].items())]
    atomic_record(folder/'cells.json',rows);atomic_record(folder/'input_observations.json',observations)
    atomic_record(folder/'selected_sources.json',list(calculation['selected_sources'].values()))
    if plan:atomic_record(folder/'repair_plan.json',plan)
    atomic_record(folder/'diff.json',list(differences))
    files={p.name:sha(p) for p in folder.iterdir() if p.is_file()}
    record=dict(schema_version='grr.repair_release.v1.b11.proposed',status='PRIVATE_REFERENCE_READY',release_id=release_id,
        vintage=vintage,format='json_reference',delta_version=None,math_policy_sha256=calculation['policy_sha256'],
        start=calculation['start'],end_inclusive=calculation['end'],knowledge_cutoff=calculation['cutoff'],
        publication_claim='private reference artifact; cutoff is not historical publication evidence',
        parent_manifest_sha256=parent['manifest_sha256'] if parent else None,parent_release_id=parent['manifest']['release_id'] if parent else None,
        repair_plan_id=plan['plan_id'] if plan else None,files_sha256=files,cell_count=len(rows),diff_count=len(differences),
        recomputed_cells_by_stage=calculation['recomputed'],alerts_enabled=False,methodology_status='draft_not_frozen',
        downstream='Person 3 exposure/episode repair and Person 4 serving pointer acceptance pending; no pointer changed')
    atomic_record(folder/'release.json',record);atomic_record(folder/'_SUCCESS',dict(manifest_sha256=sha(folder/'release.json')))
    return read(folder)


def read(folder):
    folder=Path(folder);record=json.loads((folder/'release.json').read_text(encoding='utf-8'));manifest_sha=sha(folder/'release.json')
    if json.loads((folder/'_SUCCESS').read_text(encoding='utf-8'))!={'manifest_sha256':manifest_sha}:raise ValueError('No committed B11 vintage')
    for name,expected in record['files_sha256'].items():
        path=(folder/name).resolve()
        if path.parent!=folder.resolve() or sha(path)!=expected:raise ValueError('B11 file digest mismatch')
    rows=json.loads((folder/'cells.json').read_text(encoding='utf-8'))
    cells={(r['region_kind'],r['region_id'],r['day'],r['stage']):r['value'] for r in rows}
    if len(cells)!=record['cell_count'] or len(cells)!=len(rows):raise ValueError('B11 count/key mismatch')
    selected=json.loads((folder/'selected_sources.json').read_text(encoding='utf-8'))
    sources={(r['region_kind'],r['region_id'],r['day']):r for r in selected}
    if len(sources)!=len(selected):raise ValueError('Duplicate selected source key')
    return dict(manifest=record,manifest_sha256=manifest_sha,calculation=dict(cells=cells,selected_sources=sources,start=record['start'],end=record['end_inclusive'],cutoff=record['knowledge_cutoff'],policy_sha256=record['math_policy_sha256']))
