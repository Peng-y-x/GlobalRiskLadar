import unittest,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from shared_kafka_config import client_options,ENDPOINT,TOPICS

class SharedProfileTests(unittest.TestCase):
    def setUp(self):
        self.folder=Path(__file__).resolve().parent/'private-fixture'
        self.profile={'kafka.bootstrap.servers':ENDPOINT,'subscribe':','.join(TOPICS),'groupIdPrefix':'grr-p2-spark',
          'kafka.security.protocol':'SSL','kafka.ssl.keystore.type':'PEM','kafka.ssl.truststore.type':'PEM',
          'kafka.ssl.endpoint.identification.algorithm':'https','startingOffsets':'earliest','failOnDataLoss':'true',
          'kafka.ssl.keystore.location':str(self.folder/'reader.pem'),'kafka.ssl.truststore.location':str(self.folder/'ca.pem')}
    def test_dedicated_p2_group_retains_verified_transport(self):
        options=client_options(self.profile,self.folder,'shared-live-v1')
        self.assertEqual(options['groupIdPrefix'],'grr-p2-shared-live-v1')
        self.assertEqual(self.profile['groupIdPrefix'],'grr-p2-spark')
    def test_other_role_cannot_be_selected(self):
        self.profile['groupIdPrefix']='grr-p1-spark'
        with self.assertRaisesRegex(ValueError,'Person 2'):client_options(self.profile,self.folder,'test')
    def test_tls_and_offset_guards_cannot_be_relaxed(self):
        for key,value in [('kafka.security.protocol','PLAINTEXT'),('kafka.ssl.endpoint.identification.algorithm',''),('failOnDataLoss','false')]:
            with self.subTest(key=key),self.assertRaises(ValueError):client_options(dict(self.profile,**{key:value}),self.folder,'test')
    def test_other_topic_or_identity_cannot_be_selected(self):
        for key,value in [('subscribe','private-topic'),('kafka.ssl.keystore.location',str(self.folder.parent/'reader.pem'))]:
            with self.subTest(key=key),self.assertRaises(ValueError):client_options(dict(self.profile,**{key:value}),self.folder,'test')
    def test_new_unreviewed_options_are_rejected(self):
        with self.assertRaises(ValueError):client_options(dict(self.profile,**{'kafka.group.id':'grr-p1-stolen'}),self.folder,'test')

if __name__=='__main__':unittest.main()
