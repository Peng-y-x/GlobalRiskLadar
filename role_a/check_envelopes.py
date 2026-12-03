"""Validate reject reasons on one real envelope, including same-ID changed content."""
import base64
import json
import sys
from pathlib import Path

from bronze import records, sha, sources, utcnow
from stream import decode

pilot=Path(sys.argv[1])
src=sources(pilot/"lastupdate.txt")[0]
row=next(records(src,pilot/"sample"/src["filename"],"check","envelope-check",utcnow()))
def reason(value):
    return decode(json.dumps(value).encode())[-1]
assert reason(row) is None
assert decode(b"{")[-1]=="malformed_envelope"
assert reason(dict(row,payload_sha256="0"*64))=="payload_hash_mismatch"
assert reason(dict(row,record_id="wrong"))=="record_identity_mismatch"
assert reason(dict(row,file_id="wrong"))=="file_identity_mismatch"
assert reason(dict(row,line_no=0))=="invalid_version_or_line"
raw=b"changed content\n"
changed=dict(row,raw_b64=base64.b64encode(raw).decode(),payload_sha256=sha(raw))
assert reason(changed) is None and changed["record_id"]==row["record_id"] and changed["payload_sha256"]!=row["payload_sha256"]
print("ENVELOPE_CHECK_OK valid=1 rejected=5 same_id_content_conflict_pair=1")
