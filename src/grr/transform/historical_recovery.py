"""Control-only checkpoint budgeting and explicit prior-run Silver lineage."""
from .as_of import digest

PRIOR_CODE_SHA256 = '4e012b2000c278105abeabd0c9998b7fa5b55966800c876a1365dbea8bea74d2'


class BatchYield(Exception):
    def __init__(self, label):
        self.label = label
        super().__init__(label)


class CommitBudget:
    def __init__(self, limit):
        if type(limit) is not int or limit < 1:
            raise ValueError('Positive checkpoint budget required')
        self.limit = limit
        self.count = 0

    def committed(self, label):
        self.count += 1
        if self.count >= self.limit:
            raise BatchYield(label)


def validate_reuse(contract, receipt, *, source, closeout_sha256, kind, month, items, root):
    if (contract.get('root') != root or contract.get('source') != source
            or contract.get('code_sha256') != PRIOR_CODE_SHA256
            or contract.get('closeout_sha256') != closeout_sha256
            or contract.get('pilot') is not False or contract.get('source_version') != 0
            or contract.get('alerts_enabled') is not False):
        raise ValueError('Prior Silver contract is not the verified original run')
    if (receipt.get('contract_sha256') != digest(contract)
            or receipt.get('status') != 'SILVER_COMMITTED'
            or receipt.get('kind') != kind or receipt.get('month') != month
            or receipt.get('data_mode') != 'real'
            or receipt.get('original_file_content_digests') != 'all_match'):
        raise ValueError('Prior Silver receipt identity or provenance differs')
    expected = {r['source_day']: r['rows'] for r in items}
    observed = {r['source_day']: r['rows'] for r in receipt['reconciliation']}
    if expected != observed or receipt['rows'] != sum(expected.values()):
        raise ValueError('Prior Silver source dates/counts differ')
    prefix = root + '/attempts/silver-' + kind + '-' + month + '-'
    if not receipt['uri'].startswith(prefix) or not receipt['files']:
        raise ValueError('Prior Silver output outside original run')
    for item in receipt['files']:
        # HDFS inventory paths may have an explicit nameservice prefix.
        path = item['path']
        if path.startswith('hdfs://'):
            path = '/' + path.split('/', 3)[3]
        if not path.startswith(receipt['uri'] + '/') or '..' in path.split('/'):
            raise ValueError('Prior Silver file outside receipt')
    return {'root': root, 'receipt_sha256': digest(receipt),
            'contract_sha256': digest(contract), 'code_sha256': PRIOR_CODE_SHA256}
