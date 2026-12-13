"""Locate the immutable upstream handoff without overwriting this checkout's role_a."""
import hashlib
from pathlib import Path

HANDOFF_COMMIT = '6ff29c8862ad36026ec97119ec4990ba23fc002d'
VERIFIER_SHA256 = '7b001c931426b17f2702e844344931d8d84654ff88e807fb7dc8c760ed85b840'


def handoff_verifier(project):
    root = Path(project).resolve()
    script = root/'role_a/verify_handoff.py'
    required = [script, root/'role_a/dataproc-evidence.json',
                root/'role_a/formal/closeout/SHA256SUMS',
                root/'role_a/formal/closeout/summary.json']
    missing = [str(p.relative_to(root)) for p in required if not p.is_file()]
    if missing:
        raise ValueError('Incomplete --handoff-project; use upstream commit '+HANDOFF_COMMIT+
                         '; missing: '+', '.join(missing))
    if hashlib.sha256(script.read_bytes()).hexdigest() != VERIFIER_SHA256:
        raise ValueError('Handoff verifier differs from pinned upstream commit '+HANDOFF_COMMIT)
    return script
