"""Consumer smoke check. Supply the absolute HDFS path to the immutable release.json."""
import json
import subprocess
import sys


def check_counts(rows, files):
    # Spark groupBy produces no group for an empty archive member.
    expected = {f["file_id"]: f["rows"] for f in files if f["rows"] != 0}
    if rows != expected:
        raise ValueError("Per-file row count mismatch")


def main():
    from pyspark.sql import SparkSession, functions as F

    manifest=json.loads(subprocess.check_output(["hdfs","dfs","-cat",sys.argv[1]],text=True))
    spark=SparkSession.builder.appName("grr-bronze-consumer").getOrCreate()
    try:
        data=spark.read.format("delta").option("versionAsOf",manifest["delta_version"]).load(manifest["bronze_path"])
        if data.select("record_id").distinct().count()!=manifest["rows_accepted"]:
            raise ValueError("Record identity mismatch")
        rows={r.file_id:r["count"] for r in data.groupBy("file_id").count().collect()}
        check_counts(rows, manifest["files"])
        if data.where(F.sha2("raw_payload",256)!=F.col("payload_sha256")).take(1):
            raise ValueError("Unreadable original payload")
        for r in data.groupBy("feed").count().orderBy("feed").collect(): print("FEED",r.feed,r["count"])
        for r in data.filter("line_no=1").select("feed","raw_payload").collect():
            raw=bytes(r.raw_payload).removesuffix(b"\n").removesuffix(b"\r")
            print("FIRST_ROW",r.feed,"tab_separated_fields",len(raw.split(b"\t")))
        print("CONSUMER_OK",manifest["release_id"],spark.sparkContext.applicationId)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
