import unittest
from datetime import date,timedelta
from grr.validation.evaluate_comparisons import rank_series,asset_rows,stable_sigmoid
from grr.validation.baseline import prior_rank
class ComparisonTests(unittest.TestCase):
 def test_rank_ties_calendar_future(self):
  d=date(2024,1,1);vals={d+timedelta(days=i):i%5 for i in range(430)}
  vals[d+timedelta(days=2)]=None
  r=rank_series(vals)
  for day,score in r.items(): self.assertAlmostEqual(score,prior_rank(vals,day))
  before=dict(r);vals[d+timedelta(days=431)]=1000000
  self.assertEqual(before,{k:v for k,v in rank_series(vals).items() if k<d+timedelta(days=431)})
 def test_threshold_history_and_neighborhood(self):
  d=date(2023,1,1);end=d+timedelta(days=366)
  weights={'a':1.,'b':.5,'c':.1};cfg={'minimum_cells':2,'minimum_weight_fraction':.2,'threshold_min_days':300}
  values={d+timedelta(days=i):{'a':80,'b':40} for i in range(366)}
  r=asset_rows(weights,values,d,end,cfg);nr=asset_rows(weights,values,d,end,cfg,True)
  self.assertAlmostEqual(r[d]['score'],200/3);self.assertEqual(nr[d]['score'],120)
  self.assertIsNone(r[d+timedelta(days=299)]['threshold'])
  self.assertAlmostEqual(r[d+timedelta(days=300)]['threshold'],200/3)
  values[d+timedelta(days=301)]={'a':90}
  n=asset_rows(weights,values,d,end,cfg);self.assertIsNone(n[d+timedelta(days=301)]['score'])
  self.assertEqual(n[d+timedelta(days=301)]['threshold'],r[d+timedelta(days=301)]['threshold'])
 def test_sigmoid(self):
  self.assertEqual(stable_sigmoid(0),50);self.assertEqual(stable_sigmoid(-1000),0);self.assertEqual(stable_sigmoid(1000),100)
if __name__=='__main__':unittest.main()
