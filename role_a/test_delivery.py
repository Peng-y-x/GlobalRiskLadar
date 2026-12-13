"""Offline regression checks for the cross-role evidence and credential redaction."""
import contextlib
import io
import json
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import check_delivery
import doctor


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.cycle = check_delivery.read("docs/parsing-scoring/evidence/shared-v2-integration.json")["cycles"][1]

    def test_repeated_partition(self):
        self.cycle["offsets"].append(self.cycle["offsets"][0])
        with self.assertRaisesRegex(ValueError,"Repeated partition"):
            check_delivery.partitions(self.cycle)

    def test_missing_partition(self):
        self.cycle["offsets"].pop()
        with self.assertRaisesRegex(ValueError,"Partition coverage"):
            check_delivery.partitions(self.cycle)

    def test_gap(self):
        self.cycle["offsets"][0]["first"]+=1
        with self.assertRaisesRegex(ValueError,"Non-contiguous"):
            check_delivery.partitions(self.cycle)

    def test_wrong_count(self):
        self.cycle["source_rows"]+=1
        with self.assertRaisesRegex(ValueError,"Delivery count"):
            check_delivery.partitions(self.cycle)

    def test_report_has_no_credentials(self):
        output=io.StringIO()
        with patch.dict(os.environ,{"DATABASE_URL":"postgresql://example:FAKE_PASSWORD@localhost:5432/x",
                                    "GRR_KAFKA_BOOTSTRAP":"localhost:1234"}), \
             patch("doctor.socket.create_connection",side_effect=OSError("FAKE_PASSWORD")), \
             contextlib.redirect_stdout(output):
            doctor.main(SimpleNamespace(profile="fixture",member=None))
        self.assertNotIn("FAKE_PASSWORD",output.getvalue())
        self.assertEqual(json.loads(output.getvalue())["DATABASE_URL"],"unreachable")

    def test_provisional_scores_never_become_alerts(self):
        result=check_delivery.reconcile()
        self.assertEqual(result["p3_common_days"],0)
        self.assertIsNone(result["alert_metrics"])
        self.assertFalse(result["publication"])


if __name__=="__main__":
    unittest.main()
