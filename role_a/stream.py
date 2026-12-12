"""One available-now Kafka query. All table and checkpoint paths belong to one query/run."""
import argparse
import base64
import json
import os
import re
from pathlib import Path

from bronze import SCHEMA_VERSION, FEEDS, identity, sha
from pyspark.sql import SparkSession, functions as F, types as T

STRINGS = ("schema_version release_id ingest_run_id ingested_utc feed file_id canonical_url manifest_md5 "
           "archive_member available_utc record_id payload_sha256").split()
SCHEMA = T.StructType([T.StructField(k,T.StringType()) for k in STRINGS] + [
    T.StructField("line_no",T.LongType()), T.StructField("raw_payload",T.BinaryType()), T.StructField("reason",T.StringType())])


def decode(data):
    try:
        row = json.loads(bytes(data))
        if any(not isinstance(row[k],str) or not row[k] for k in STRINGS):
            raise ValueError("invalid_metadata")
        n = row["line_no"]
        if type(n) is not int or n < 1 or row["schema_version"] != SCHEMA_VERSION:
            raise ValueError("invalid_version_or_line")
        from datetime import datetime, timedelta
        for field in ("ingested_utc","available_utc"):
            t = datetime.fromisoformat(row[field].replace("Z","+00:00"))
            if t.utcoffset() != timedelta(0):
                raise ValueError("invalid_timestamp")
        name = re.fullmatch(r"https://data\.gdeltproject\.org/gdeltv2/(\d{14})\.(export\.CSV|mentions\.CSV|gkg\.csv)\.zip",row["canonical_url"],re.I)
        if not name or FEEDS[name[2].lower()] != row["feed"] or not re.fullmatch("[0-9a-f]{32}",row["manifest_md5"]):
            raise ValueError("invalid_source")
        raw = base64.b64decode(row["raw_b64"], validate=True)
        if not raw or sha(raw) != row["payload_sha256"]:
            raise ValueError("payload_hash_mismatch")
        if identity(row["feed"],row["canonical_url"],row["manifest_md5"]) != row["file_id"]:
            raise ValueError("file_identity_mismatch")
        if identity(row["file_id"],row["archive_member"],n) != row["record_id"]:
            raise ValueError("record_identity_mismatch")
        return tuple(row[k] for k in STRINGS) + (n,raw,None)
    except (TypeError,KeyError,ValueError,OverflowError) as exc:
        reason = str(exc) if str(exc) in {"invalid_metadata","invalid_version_or_line","invalid_timestamp",
                 "invalid_source","payload_hash_mismatch","file_identity_mismatch","record_identity_mismatch"} else "malformed_envelope"
        return (None,)*(len(STRINGS)+2)+(reason,)


def execute(spark,a):
    prefix = a.root.rstrip("/")
    if not re.fullmatch(r"(?:hdfs://[A-Za-z0-9.:-]*)?/[A-Za-z0-9_./=-]+",prefix) or ".." in prefix.split("/"):
        raise ValueError("Use a dedicated absolute filesystem namespace")
    offsets, target = prefix+"/deliveries", prefix+"/bronze_records"
    target = getattr(a,"canonical_target",target)
    spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{target}` ("+
              ", ".join(k+" STRING" for k in STRINGS)+", line_no BIGINT, raw_payload BINARY) USING DELTA")
    opts=json.loads(Path(os.environ["GRR_SPARK_KAFKA_CONFIG"]).read_text()) if os.environ.get("GRR_SPARK_KAFKA_CONFIG") else {}
    if any(not k.startswith("kafka.") for k in opts):
        raise ValueError("Spark Kafka client options must use the kafka. prefix")
    if os.environ.get("GRR_GROUP_PREFIX"):
        opts["groupIdPrefix"] = os.environ["GRR_GROUP_PREFIX"]
    stream = (spark.readStream.format("kafka").options(**opts).option("kafka.bootstrap.servers",a.broker)
              .option("subscribe",a.topics).option("startingOffsets",a.starting_offsets)
              .option("failOnDataLoss","true").load())
    def persist(batch,epoch):
        decoded = batch.select("topic","partition","offset","value",F.udf(decode,SCHEMA)("value").alias("r")).select(
            "topic","partition","offset","value","r.*").cache()
        try:
            # Versioned transport audit includes every malformed envelope for quarantine and reprocessing.
            decoded.write.format("delta").mode("append").option("txnAppId",a.root).option("txnVersion",epoch).save(offsets)
            valid = decoded.where("reason is null").drop("topic","partition","offset","value","reason")
            if valid.groupBy("record_id").agg(F.countDistinct("payload_sha256").alias("n")).where("n > 1").take(1):
                raise ValueError("Within-batch record ID conflict; inspect deliveries")
            valid.dropDuplicates(["record_id"]).createOrReplaceTempView("incoming")
            if batch.sparkSession.sql(f"SELECT i.record_id FROM incoming i JOIN delta.`{target}` t ON t.record_id=i.record_id "
                         "WHERE i.payload_sha256 <> t.payload_sha256 LIMIT 1").take(1):
                raise ValueError("Previously committed record ID conflict; inspect deliveries")
            batch.sparkSession.sql(f"MERGE INTO delta.`{target}` t USING incoming i ON t.record_id=i.record_id WHEN NOT MATCHED THEN INSERT *")
            if a.fail_after_merge:
                raise RuntimeError("DRILL_POST_MERGE_PRE_CHECKPOINT")
        finally:
            decoded.unpersist()
    checkpoint=a.checkpoint or prefix+"/checkpoint"
    query = stream.writeStream.foreachBatch(persist).option("checkpointLocation",checkpoint).trigger(availableNow=True).start()
    query.awaitTermination()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    for arg in ("broker","topics","root"):
        p.add_argument("--"+arg,required=True)
    p.add_argument("--starting-offsets",default="earliest")
    p.add_argument("--checkpoint",help="Dedicated durable path for this environment, scenario and query version")
    p.add_argument("--fail-after-merge",action="store_true")
    args = p.parse_args()
    spark = SparkSession.builder.appName("grr-stream-bronze-v1").getOrCreate()
    try:
        execute(spark,args)
    finally:
        spark.stop()
