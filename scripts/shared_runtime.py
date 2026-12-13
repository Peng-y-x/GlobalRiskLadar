"""Resolve private runtime locations without embedding a developer's home path."""
from pathlib import Path
import re


def owner_namespace(login):
    if not re.fullmatch(r'[a-z][a-z0-9_]{1,63}', login):
        raise ValueError('Safe Unix login required for the private HDFS namespace')
    return '/user/'+login


def shared_runtime(work, deps, delta_dir, *, home, login):
    work=Path(work).resolve();home=Path(home).resolve()
    if work.parent != home or not re.fullmatch(r'grr-shared-kafka\.[A-Za-z0-9_]+',work.name):
        raise ValueError('Prepared grr-shared-kafka.* work directory directly under your home required')
    paths=dict(work=work,deps=Path(deps).resolve(),delta=Path(delta_dir).resolve())
    if any(not p.is_dir() for p in paths.values()):
        raise ValueError('Prepared work, Python dependency and Delta JAR directories required')
    account=owner_namespace(login)
    return dict(**paths,root=account+'/global-risk-radar/streaming/'+work.name,quota_root=account)
