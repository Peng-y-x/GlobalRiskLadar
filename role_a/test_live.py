import os
import tempfile
import unittest
from datetime import timedelta
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

from live import inventory, slot_args
from producer import instant


def pair(stamp):
    return [f"100 {'a'*32} https://data.gdeltproject.org/gdeltv2/{stamp}.{name}.CSV.zip\n"
            for name in ("export", "mentions")]


class LiveTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(tmp.name)
        self.stamps = ["20240325000000", "20240325001500", "20240325003000", "20240325004500"]

    @staticmethod
    def poll(latest, master):
        def serve(url, **kwargs):
            data = latest if url.endswith("lastupdate.txt") else master
            return BytesIO("".join(data).encode())
        with patch("live.urllib.request.urlopen", side_effect=serve):
            return inventory()

    def test_repeat_and_skip(self):
        a,b,c,d = self.stamps
        self.assertEqual(self.poll(pair(b), pair(a)), [a,b])
        Path(a+".done").touch()
        Path(b+".done").touch()
        self.assertEqual(self.poll(pair(b), []), [])
        self.assertEqual(self.poll(pair(d), pair(c)), [c,d])
        self.assertEqual(self.poll(pair(d), []), [c,d])

    def test_missing_feed_recovers_without_blocking_new_pair(self):
        a,b,c,_ = self.stamps
        self.assertEqual(self.poll(pair(b)[:1], pair(a)), [a])
        self.assertIn(b, Path("gaps.json").read_text())
        Path(a+".done").touch()
        with patch("live.time.time", return_value=10**11):
            self.assertEqual(self.poll(pair(c), pair(b)), [b,c])
        self.assertEqual(Path("gaps.json").read_text(), "{}")

    def test_configuration(self):
        a = slot_args(self.stamps[0], "127.0.0.1:1")
        self.assertEqual(instant(a.end)-instant(a.start), timedelta(minutes=15))
        self.assertEqual(a.limit_per_file, 0)
        self.assertEqual(set(a.feeds), {"events","mentions"})
        self.assertTrue(a.fetch)


if __name__ == "__main__":
    unittest.main()
