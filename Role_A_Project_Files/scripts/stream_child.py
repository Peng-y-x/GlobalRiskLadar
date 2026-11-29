import json,sys
from pathlib import Path
from pyspark.sql import SparkSession,functions as F
addr,directory=sys.argv[1:]
root=Path(directory)
spark=SparkSession.builder.appName('isolated-kafka-delta-checkpoint').getOrCreate()
try:
    target=(root/'delta').as_uri()
    checkpoint=(root/'checkpoint').as_uri()
    spark.sql(f"CREATE TABLE delta.`{target}` (id STRING, payload_sha256 STRING, source_file STRING, line LONG) USING DELTA")
    feed=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',addr).option('subscribe','pilot-events,pilot-mentions').option('startingOffsets','earliest').option('failOnDataLoss','true').load())
    def persist(batch,epoch):
        body=F.col('value').cast('string')
        unique=(batch.select(F.get_json_object(body,'$.record_id').alias('id'),F.get_json_object(body,'$.payload_sha256').alias('payload_sha256'),F.get_json_object(body,'$.source_file').alias('source_file'),F.get_json_object(body,'$.line').cast('long').alias('line')).dropDuplicates(['id']))
        unique.createOrReplaceTempView('messages')
        batch.sparkSession.sql(f"MERGE INTO delta.`{target}` t USING messages s ON t.id=s.id WHEN NOT MATCHED THEN INSERT *")
        if not (root/'injected').exists():
            (root/'injected').write_text(str(epoch))
            raise RuntimeError('CONTROLLED_STOP_AFTER_DELTA_MERGE')
    def start():
        return feed.writeStream.foreachBatch(persist).option('checkpointLocation',checkpoint).trigger(availableNow=True).start()
    try: start().awaitTermination(120)
    except Exception as e:
        if 'CONTROLLED_STOP_AFTER_DELTA_MERGE' not in str(e): raise
    else: raise AssertionError('Expected injected failure')
    query=start()
    if not query.awaitTermination(120): raise RuntimeError('Streaming restart timed out')
    facts=json.loads((root/'expected.json').read_text())
    final=spark.read.format('delta').load(target)
    assert final.count()==len(facts)
    assert {r.id:r.payload_sha256 for r in final.select('id','payload_sha256').collect()}==facts
    completed=[p for p in query.recentProgress if p['numInputRows']]
    assert sum(p['numInputRows'] for p in completed)==110,completed
    offsets=completed[-1]['sources'][0]['endOffset']
    assert sum(v for parts in offsets.values() for v in parts.values())==110
    assert any((root/'checkpoint'/'commits').glob('[0-9]*'))
    print('STREAM_DELTA_OK input_offsets=110 unique_rows=100 post_merge_restart=passed checkpoint=committed',flush=True)
finally: spark.stop()
