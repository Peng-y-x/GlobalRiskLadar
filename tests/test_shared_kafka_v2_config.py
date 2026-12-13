import sys,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from shared_kafka_v2_config import client_options,ENDPOINTS,TOPICS

class SharedV2ProfileTests(unittest.TestCase):
    def setUp(self):
        self.folder=Path(__file__).resolve().parent/'private-v2-fixture'
        self.profile={'kafka.bootstrap.servers':','.join(sorted(ENDPOINTS)),'subscribe':','.join(TOPICS),'groupIdPrefix':'grr-p2-spark',
          'kafka.security.protocol':'SSL','kafka.ssl.keystore.type':'PEM','kafka.ssl.truststore.type':'PEM',
          'kafka.ssl.endpoint.identification.algorithm':'https','startingOffsets':'earliest','failOnDataLoss':'true',
          'kafka.ssl.keystore.location':str(self.folder/'reader.pem'),'kafka.ssl.truststore.location':str(self.folder/'ca.pem')}
    def test_v2_accepts_three_brokers_and_dedicated_p2_group(self):
        result=client_options(self.profile,self.folder,'v2-check')
        self.assertEqual(result['groupIdPrefix'],'grr-p2-v2-check')
        self.assertEqual(self.profile['groupIdPrefix'],'grr-p2-spark')
    def test_old_or_unknown_brokers_are_rejected(self):
        for value in ('127.0.0.1:46923','192.168.1.70:43491',','.join(sorted(ENDPOINTS))+',example.org:9092'):
            with self.subTest(value=value),self.assertRaises(ValueError):client_options(dict(self.profile,**{'kafka.bootstrap.servers':value}),self.folder,'test')
    def test_other_roles_topics_or_groups_are_rejected(self):
        for key,value in [('groupIdPrefix','grr-p1-spark'),('subscribe','grr-live-core-v1-events,grr-live-core-v1-mentions'),('kafka.group.id','grr-p1-group')]:
            with self.subTest(key=key),self.assertRaises(ValueError):client_options(dict(self.profile,**{key:value}),self.folder,'test')
    def test_tls_offset_and_identity_guards_remain_mandatory(self):
        for key,value in [('kafka.security.protocol','PLAINTEXT'),('kafka.ssl.endpoint.identification.algorithm',''),('failOnDataLoss','false'),('kafka.ssl.keystore.location',str(self.folder.parent/'reader.pem'))]:
            with self.subTest(key=key),self.assertRaises(ValueError):client_options(dict(self.profile,**{key:value}),self.folder,'test')

if __name__=='__main__':unittest.main()
