"""Read-only eight-partition shared-v2 freshness; calibration remains a separate gate."""
import argparse,base64,hashlib,json
from datetime import datetime,timezone
from pathlib import Path
from check_shared_live_health import assess,instant
from shared_kafka_v2_config import TOPICS,load_options


def topic_summary(topic,rows,partitions):
    if not rows:raise ValueError('No retained live messages: '+topic)
    return dict(topic=topic,end_offset_exclusive=sum(x['end_offset_exclusive'] for x in partitions),
                available_utc=max((x['available_utc'] for x in rows),key=instant),
                sent_utc=max((x['sent_utc'] for x in rows),key=instant),partitions=partitions)


def read_topics(identity_dir):
    from kafka import KafkaConsumer,TopicPartition
    opts=load_options(identity_dir,'v2-live-health')
    client=KafkaConsumer(bootstrap_servers=opts['kafka.bootstrap.servers'],group_id='grr-p2-v2-live-health',
        enable_auto_commit=False,security_protocol='SSL',ssl_cafile=str(identity_dir/'ca.pem'),
        ssl_certfile=str(identity_dir/'reader.pem'),ssl_keyfile=str(identity_dir/'reader.pem'),ssl_check_hostname=True,
        max_partition_fetch_bytes=12288,fetch_max_bytes=12288,request_timeout_ms=15000,session_timeout_ms=10000,
        api_version_auto_timeout_ms=8000)
    result=[]
    try:
        for topic in TOPICS:
            if client.partitions_for_topic(topic)!=set(range(8)):raise ValueError('Expected eight partitions: '+topic)
            parts=[TopicPartition(topic,i) for i in range(8)]
            begin=client.beginning_offsets(parts);end=client.end_offsets(parts);rows=[];metadata=[]
            for part in parts:
                meta=dict(partition=part.partition,begin_offset=begin[part],end_offset_exclusive=end[part]);metadata.append(meta)
                if end[part]<=begin[part]:continue
                client.assign([part]);client.seek(part,end[part]-1);found=[]
                for _ in range(4):
                    found=[m for batch in client.poll(timeout_ms=3000,max_records=1).values() for m in batch]
                    if found:break
                if len(found)!=1 or found[0].topic!=topic or found[0].partition!=part.partition or found[0].offset!=end[part]-1:raise ValueError('Expected partition tail not returned')
                value=json.loads(found[0].value)
                if hashlib.sha256(base64.b64decode(value['raw_b64'],validate=True)).hexdigest()!=value['payload_sha256']:raise ValueError('Tail payload hash mismatch')
                rows.append(value);meta.update(available_utc=value['available_utc'],sent_utc=value['sent_utc'])
            result.append(topic_summary(topic,rows,metadata))
        return result
    finally:client.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--identity-dir',type=Path,default=Path.home()/'.grr-team-v2')
    parser.add_argument('--readiness',type=Path)
    parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    from cryptography import x509
    pem=(args.identity_dir/'reader.pem').read_bytes();pem=pem[pem.index(b'-----BEGIN CERTIFICATE-----'):]
    expiry=x509.load_pem_x509_certificate(pem).not_valid_after_utc.isoformat()
    topics=read_topics(args.identity_dir);now=datetime.now(timezone.utc).isoformat()
    readiness=json.loads(args.readiness.read_text()) if args.readiness else dict(observed_at_utc=now,coverage_supplied=False,snapshot_registry=None,live_numeric_scoring_ready=False)
    readiness['certificate_expires_utc']=expiry
    result=assess(topics,readiness,now=now,expected_topics=TOPICS)
    result.update(feed_fresh=all(x['tail_fresh'] for x in result['topics']),transport='shared-v2',partition_inventory=topics)
    result['source_check_scope']='latest retained message in each of eight partitions per topic; does not prove continuous source coverage'
    with args.output.open('x',encoding='utf-8') as out:json.dump(result,out,indent=2);out.write('\n')
    print(json.dumps(result,sort_keys=True))
    return 0 if result['status']=='LIVE_INPUTS_READY' else 2


if __name__=='__main__':raise SystemExit(main())
