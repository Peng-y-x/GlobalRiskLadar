import unittest
from datetime import date,timedelta
from grr.validation.core import *
from grr.geo.mapping import mapping
from grr.validation.baseline import prior_rank
class TestMethods(unittest.TestCase):
    def test_labels(self):
        start=date(2024,3,25);end=start+20*DAY
        data={d:100 for d in dates(date(2022,1,1),end)}
        for d in dates(start,start+5*DAY):data[d]=0
        daily,e=labels(data,start,end)
        self.assertEqual(e[0]["onset"],"2024-03-27");self.assertEqual(e[0]["confirmation"],"2024-03-29")
        self.assertAlmostEqual(daily[2]["q7"],400/7)
        data={d:100 for d in data};data[start]=0
        self.assertEqual(labels(data,start,end)[1],[])
        data[start]=None;self.assertIsNone(labels(data,start,end)[0][0]["qualifying"])
    def test_strict_and_leap(self):
        d=date(2024,2,29);data={x:100 for x in dates(date(2022,1,1),d+DAY)}
        data[d]=0;data[d-DAY]=0;data[d-2*DAY]=90
        self.assertEqual(labels(data,d,d+DAY)[0][0]["q7"],70)
        self.assertFalse(labels(data,d,d+DAY)[0][0]["qualifying"])
        self.assertEqual(prior_year(d),date(2023,2,28))
    def test_mapping(self):
        for lat,lon in [(39.2,-76.5),(1,179.95),(89,20),(1.2,103.8)]:
            a=dict(asset_id="fixture",lat=lat,lon=lon)
            self.assertEqual(mapping(a),mapping(a,brute=True))
    def test_support(self):
        self.assertAlmostEqual(exposure({"a":1,"b":.5},{"a":80,"b":40})["score"],200/3)
        self.assertIsNone(exposure({"a":1,"b":.5},{"a":90})["score"])
        self.assertIsNone(exposure({"a":1,"b":.01,"c":.01},{"b":90,"c":90})["score"])
    def test_count_baseline(self):
        d=date(2024,3,1);hist={d-i*DAY:i for i in range(1,366)}
        hist[d]=100
        before=prior_rank(hist,d);hist[d+DAY]=100000
        self.assertAlmostEqual(before,100*100/365)
        self.assertEqual(before,prior_rank(hist,d))
    def test_threshold_future(self):
        d=date(2024,3,1);history={d-i*DAY:float(i) for i in range(1,366)}
        before=threshold(history,d);history[d]=999999;history[d+DAY]=999999
        self.assertEqual(threshold(history,d),before)
    def test_cohort(self):
        a=[dict(asset_id=i,kind="port",lat=0,lon=0) for i in ["b","a"]]
        t={x["asset_id"]:{d:0 for d in dates(date(2021,1,1),date(2022,1,1))} for x in a}
        self.assertEqual(cohort(a,t,top_ports=1),cohort(a[::-1],t,top_ports=1))
        self.assertTrue(cohort(a,t,top_ports=1)[0]["selected"])
    def test_matching(self):
        d=date(2024,3,1)
        r={d-DAY:dict(score=80,threshold=80),d:dict(score=81,threshold=80)}
        _,a=alerts(r,d-DAY,d+3*DAY)
        self.assertTrue(a[0]["known_start"])
        self.assertTrue(a[0]["alert_available_at"].startswith("2024-03-02"))
        ds=[dict(onset="2024-03-02"),dict(onset="2024-03-03"),dict(onset="2024-03-04")]
        c,m,s=match(ds,a,date(2024,5,1),set(dates(d,date(2024,5,1))))
        self.assertEqual(len(c),3);self.assertEqual(len(m),1);self.assertEqual(m[0]["lead_days"],1)
        self.assertEqual(s[0]["state"],"matched")
    def test_exact_window_and_followup(self):
        d=date(2024,3,1)
        a=[dict(episode_id="a",alert_available_at="2024-03-01T00:15:00+00:00",known_start=True)]
        c,m,st=match([dict(onset="2024-03-31")],a,date(2024,4,2),set(dates(d,date(2024,4,2))))
        self.assertEqual(m[0]["lead_days"],30)
        self.assertEqual(match([],a,date(2024,3,31),set(dates(d,date(2024,3,31))))[2][0]["state"],"censored_or_unknown")
        self.assertEqual(match([],a,date(2024,4,2),set(dates(d,date(2024,4,2))))[2][0]["state"],"unmatched_evaluable")
    def test_label_future_injection(self):
        d=date(2024,3,25);t={x:100 for x in dates(date(2022,1,1),d+DAY)}
        before=labels(t,d,d+DAY)
        t[d+DAY]=0;t[d+2*DAY]=0
        self.assertEqual(labels(t,d,d+DAY),before)
    def test_repeated_crossing(self):
        d=date(2024,3,1);seq=[0,2,0,2,0,0,2]
        rows={d+i*DAY:{"score":v,"threshold":1} for i,v in enumerate(seq)}
        _,a=alerts(rows,d,d+len(seq)*DAY)
        self.assertEqual(len(a),2)
    def test_unknown_and_censor(self):
        d=date(2024,3,1);_,a=alerts({d:dict(score=99,threshold=80)},d-DAY,d+DAY)
        self.assertFalse(a[0]["known_start"])
        self.assertEqual(match([],a,d+DAY,set())[2][0]["state"],"censored_or_unknown")
        self.assertIsNone(metrics([],[],[],0)[0]["estimate"])
if __name__=="__main__":unittest.main()
