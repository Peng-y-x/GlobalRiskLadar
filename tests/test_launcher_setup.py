import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
import historical_handoff
from shared_runtime import shared_runtime,owner_namespace


class LauncherSetupTests(unittest.TestCase):
    def test_missing_upstream_handoff_has_actionable_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError,'Incomplete --handoff-project'):
                historical_handoff.handoff_verifier(tmp)

    def test_verifier_pin_rejects_changed_code(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            for name in ('role_a/verify_handoff.py','role_a/dataproc-evidence.json','role_a/formal/closeout/SHA256SUMS','role_a/formal/closeout/summary.json'):
                p=root/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(b'fixture')
            with self.assertRaisesRegex(ValueError,'differs from pinned'):
                historical_handoff.handoff_verifier(root)
            with patch.object(historical_handoff,'VERIFIER_SHA256',hashlib.sha256(b'fixture').hexdigest()):
                self.assertEqual(historical_handoff.handoff_verifier(root),root/'role_a/verify_handoff.py')

    def test_shared_paths_follow_current_account(self):
        with tempfile.TemporaryDirectory() as tmp:
            home=Path(tmp);work=home/'grr-shared-kafka.test';deps=home/'deps';delta=home/'delta'
            for p in (work,deps,delta):p.mkdir()
            result=shared_runtime(work,deps,delta,home=home,login='teammate_nyu_edu')
            self.assertEqual(result['root'],'/user/teammate_nyu_edu/global-risk-radar/streaming/grr-shared-kafka.test')
            self.assertEqual(result['quota_root'],'/user/teammate_nyu_edu')
            with self.assertRaisesRegex(ValueError,'under your home'):
                shared_runtime(work,deps,delta,home=home/'other',login='teammate_nyu_edu')
            with self.assertRaisesRegex(ValueError,'directories required'):
                shared_runtime(work,home/'missing',delta,home=home,login='teammate_nyu_edu')

    def test_unsafe_owner_cannot_redirect_hdfs_writes(self):
        for login in ('../other','a/b','user name','root;echo'):
            with self.subTest(login=login),self.assertRaises(ValueError):owner_namespace(login)

    def test_launchers_advertise_required_prerequisites_without_spark(self):
        for name,flag in [('launch_historical.py','--handoff-project'),('launch_historical_recovery.py','--handoff-project'),('launch_shared_stream.py','--delta-dir')]:
            with self.subTest(script=name):
                result=subprocess.run([sys.executable,str(ROOT/'scripts'/name),'--help'],capture_output=True,text=True)
                self.assertEqual(result.returncode,0,result.stderr)
                self.assertIn(flag,result.stdout)


if __name__=='__main__':unittest.main()
