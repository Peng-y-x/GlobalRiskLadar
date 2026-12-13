import copy
import unittest
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from grr.transform.as_of import digest
from grr.transform.historical_recovery import BatchYield,CommitBudget,PRIOR_CODE_SHA256,validate_reuse


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.root='/user/hk4469_nyu_edu/prior'
        self.contract=dict(root=self.root,source='/source',code_sha256=PRIOR_CODE_SHA256,closeout_sha256={'x':'sha'},pilot=False,source_version=0,alerts_enabled=False)
        uri=self.root+'/attempts/silver-core-2022-06-abc'
        self.receipt=dict(contract_sha256=digest(self.contract),status='SILVER_COMMITTED',kind='core',month='2022-06',data_mode='real',original_file_content_digests='all_match',
                          reconciliation=[dict(source_day='20220628',rows=5)],rows=5,uri=uri,files=[dict(path='hdfs://cluster'+uri+'/part.parquet',bytes=10)])
        self.args=dict(source='/source',closeout_sha256={'x':'sha'},kind='core',month='2022-06',items=[dict(source_day='20220628',rows=5)],root=self.root)

    def test_checkpoint_budget_yields_only_at_limit(self):
        b=CommitBudget(2);b.committed('first')
        with self.assertRaises(BatchYield) as raised:b.committed('second')
        self.assertEqual(raised.exception.label,'second')
        self.assertEqual(b.count,2)

    def test_invalid_budget(self):
        for value in (0,-1,True,1.5):
            with self.assertRaises(ValueError):CommitBudget(value)

    def test_valid_prior_lineage(self):
        self.assertEqual(validate_reuse(self.contract,self.receipt,**self.args)['receipt_sha256'],digest(self.receipt))

    def test_changed_contract_is_rejected(self):
        for key,value in [('source','/other'),('code_sha256','0'*64),('pilot',True),('source_version',1),('alerts_enabled',True)]:
            changed=copy.deepcopy(self.contract);changed[key]=value
            with self.assertRaises(ValueError):validate_reuse(changed,self.receipt,**self.args)

    def test_changed_receipt_or_inventory_is_rejected(self):
        for key,value in [('month','2022-07'),('rows',6),('contract_sha256','0'*64),('data_mode','fixture'),('uri','/elsewhere')]:
            changed=copy.deepcopy(self.receipt);changed[key]=value
            with self.assertRaises(ValueError):validate_reuse(self.contract,changed,**self.args)
        changed=copy.deepcopy(self.receipt);changed['files'][0]['path']='/another/part.parquet'
        with self.assertRaises(ValueError):validate_reuse(self.contract,changed,**self.args)


if __name__=='__main__':unittest.main()
