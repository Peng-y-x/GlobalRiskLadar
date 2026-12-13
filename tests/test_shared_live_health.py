import sys
from pathlib import Path
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'scripts'))
from check_shared_live_health import assess, TOPICS

class LiveHealthTests(unittest.TestCase):
    def setUp(self):
        self.now = '2026-12-12T09:00:00Z'
        self.topics = [dict(topic=t, end_offset_exclusive=100, available_utc='2026-12-12T08:45:00Z', sent_utc='2026-12-12T08:50:00Z') for t in TOPICS]
        self.ready = dict(observed_at_utc=self.now, coverage_supplied=True, snapshot_registry='/private/verified', live_numeric_scoring_ready=True, certificate_expires_utc='2026-12-13T06:24:50Z')
    def check(self):
        return assess(self.topics, self.ready, now=self.now)
    def test_fresh_topics_still_require_calibration(self):
        self.ready.update(coverage_supplied=False, snapshot_registry=None, live_numeric_scoring_ready=False)
        result=self.check()
        self.assertEqual(result['status'], 'LIVE_INPUTS_BLOCKED')
        self.assertEqual(len(result['blockers']), 3)
    def test_one_stalled_topic_blocks_readiness(self):
        self.topics[0]['available_utc']='2026-12-12T05:15:00Z'
        self.assertEqual(self.check()['status'], 'LIVE_INPUTS_BLOCKED')
    def test_recent_retransmission_does_not_hide_old_slot(self):
        for row in self.topics:row['available_utc']='2026-12-12T05:15:00Z'
        self.assertTrue(all(not r['tail_fresh'] for r in self.check()['topics']))
    def test_old_green_readiness_evidence_does_not_pass(self):
        self.ready['observed_at_utc']='2026-12-12T08:00:00Z'
        self.assertEqual(self.check()['status'], 'LIVE_INPUTS_BLOCKED')
    def test_missing_topic_or_future_clock_fails_closed(self):
        with self.assertRaises(ValueError):assess(self.topics[:1],self.ready,now=self.now)
        self.topics[0]['sent_utc']='2026-12-12T10:00:00Z'
        self.assertEqual(self.check()['status'], 'LIVE_INPUTS_BLOCKED')
    def test_expired_identity_blocks_readiness(self):
        self.ready['certificate_expires_utc']='2026-12-12T08:59:00Z'
        self.assertEqual(self.check()['status'], 'LIVE_INPUTS_BLOCKED')
    def test_ready_inputs_never_enable_alerts_or_publication(self):
        result=self.check()
        self.assertEqual(result['status'], 'LIVE_INPUTS_READY')
        self.assertFalse(result['alerts_enabled'])
        self.assertEqual(result['publication'], 'ON_HOLD')

if __name__=='__main__':unittest.main()
