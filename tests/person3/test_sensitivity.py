import unittest
from datetime import date,timedelta
from grr.validation.evaluate_sensitivity import calibrate

class SensitivityTests(unittest.TestCase):
    def rows(self,n=410):
        start=date(2023,1,1)
        return {start+timedelta(days=i):dict(score=float(i),threshold_valid_days=min(i,365),threshold=float(i-min(i,365)+__import__('math').ceil(.98*min(i,365))-1) if i>=300 else None) for i in range(n)}
    def test_original_exact(self):
        rows=self.rows()
        self.assertEqual(calibrate(rows,300),rows)
    def test_first_threshold(self):
        rows=self.rows()
        start=min(rows)
        for minimum in (60,90,120,180,300):
            out=calibrate(rows,minimum)
            self.assertIsNone(out[start+timedelta(days=minimum-1)]['threshold'])
            self.assertEqual(out[start+timedelta(days=minimum)]['threshold'],__import__('math').ceil(.98*minimum)-1)
    def test_future_injection(self):
        rows=self.rows(); cutoff=min(rows)+timedelta(days=220)
        updated={d:dict(r,score=99999.) if d>cutoff else r for d,r in rows.items()}
        for n in (60,90,120,180):
            self.assertEqual({d:r for d,r in calibrate(rows,n).items() if d<=cutoff},{d:r for d,r in calibrate(updated,n).items() if d<=cutoff})
    def test_null_days_do_not_count_and_expiration(self):
        start=date(2023,1,1)
        rows={start+timedelta(days=i):dict(score=1. if i==0 else None,threshold_valid_days=1 if 1<=i<=365 else 0,threshold=None) for i in range(367)}
        out=calibrate(rows,1)
        self.assertEqual(out[start+timedelta(days=365)]['threshold'],1.)
        self.assertIsNone(out[start+timedelta(days=366)]['threshold'])
if __name__=='__main__':unittest.main()
