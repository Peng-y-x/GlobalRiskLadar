"""Owner-private A09-compatible Kafka sink with CDF enabled at table creation."""
import argparse
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'role_a'))
from pyspark.sql import SparkSession
from stream import execute,STRINGS

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('broker','topics','root'):p.add_argument('--'+name,required=True)
    p.add_argument('--starting-offsets',default='earliest');p.add_argument('--checkpoint');p.add_argument('--fail-after-merge',action='store_true');a=p.parse_args()
    # execute() validates the root before use; apply the same restriction before SQL.
    import re
    if not re.fullmatch(r'(?:hdfs://[A-Za-z0-9.:-]*)?/[A-Za-z0-9_./=-]+',a.root) or '..' in a.root.split('/'):raise ValueError('Private safe root required')
    spark=SparkSession.builder.appName('grr-private-kafka-bronze-cdf').getOrCreate();spark.sparkContext.setLogLevel('WARN')
    try:
        target=a.root.rstrip('/')+'/bronze_records'
        spark.sql(f'CREATE TABLE IF NOT EXISTS delta.`{target}` ('+', '.join(k+' STRING' for k in STRINGS)+
            ", line_no BIGINT, raw_payload BINARY) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
        execute(spark,a)
        print('GRR_BRONZE_CDF_OK',flush=True)
    finally:spark.stop()
