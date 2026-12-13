import sys,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from check_shared_live_health import assess
from check_shared_v2_health import topic_summary
from shared_kafka_v2_config import TOPICS


class V2HealthTests(unittest.TestCase):
    def test_quiet_partition_does_not_mask_fresh_topic_tail(self):
        rows=[dict(available_utc='2026-12-12T17:00:00Z',sent_utc='2026-12-12T17:01:00Z'),dict(available_utc='2026-12-12T19:00:00Z',sent_utc='2026-12-12T19:01:00Z')]
        item=topic_summary(TOPICS[0],rows,[dict(end_offset_exclusive=2),dict(end_offset_exclusive=3)])
        self.assertEqual(item['end_offset_exclusive'],5)
        self.assertEqual(item['available_utc'],'2026-12-12T19:00:00Z')

    def test_fresh_v2_topics_do_not_bypass_missing_calibration(self):
        topics=[dict(topic=t,end_offset_exclusive=10,available_utc='2026-12-12T19:00:00Z',sent_utc='2026-12-12T19:01:00Z') for t in TOPICS]
        readiness=dict(observed_at_utc='2026-12-12T19:02:00Z',certificate_expires_utc='2026-12-13T19:00:00Z')
        result=assess(topics,readiness,now='2026-12-12T19:02:00Z',expected_topics=TOPICS)
        self.assertTrue(all(x['tail_fresh'] for x in result['topics']))
        self.assertEqual(result['status'],'LIVE_INPUTS_BLOCKED')

    def test_empty_retention_is_not_declared_fresh(self):
        with self.assertRaises(ValueError):topic_summary(TOPICS[0],[],[])


if __name__=='__main__':unittest.main()
