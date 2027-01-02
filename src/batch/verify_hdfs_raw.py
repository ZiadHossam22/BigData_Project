"""Verify the raw data that was loaded into HDFS (row counts per month/file).

Run on the Spark cluster:
  docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --driver-memory 1g --executor-memory 2g /opt/project/src/batch/verify_hdfs_raw.py

Reads every column as STRING with an explicit schema (no inferSchema) and compares the counts
with the local validation report (reports/ingestion/raw_validation_local.json, produced by
scripts/validate_raw_data.py). Counts are compared, never forced. Writes
reports/ingestion/hdfs_verification.json.
"""
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

RAW = os.environ.get("RAW_HDFS_PATH", "hdfs://namenode:9000/citibike/raw")
LOCAL_REPORT = os.environ.get("LOCAL_REPORT", "/opt/project/reports/ingestion/raw_validation_local.json")
OUT = os.environ.get("HDFS_VERIFY_OUT", "/opt/project/reports/ingestion/hdfs_verification.json")
MONTHS = [f"2025{m:02d}" for m in range(1, 8)]
COLS = ["ride_id", "rideable_type", "started_at", "ended_at", "start_station_name",
        "start_station_id", "end_station_name", "end_station_id", "start_lat", "start_lng",
        "end_lat", "end_lng", "member_casual"]
SCHEMA = StructType([StructField(c, StringType(), True) for c in COLS])


def main() -> int:
    spark = SparkSession.builder.appName("PHASE2-verify-hdfs-raw").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # header=true strips the header of EVERY file; FAILFAST would abort on malformed rows,
    # PERMISSIVE + corrupt column lets us count them instead.
    schema = SCHEMA.add(StructField("_corrupt", StringType(), True))
    df = (spark.read.schema(schema).option("header", "true").option("mode", "PERMISSIVE")
          .option("columnNameOfCorruptRecord", "_corrupt")
          .csv(f"{RAW}/*/*.csv")
          .withColumn("_file", F.input_file_name()).cache())

    per_file = {r["f"]: r["n"] for r in df.groupBy(F.regexp_extract("_file", r"([^/]+\.csv)$", 1).alias("f"))
                .agg(F.count("*").alias("n")).collect()}
    per_month = {m: sum(n for f, n in per_file.items() if f.startswith(m)) for m in MONTHS}
    total = df.count()
    corrupt = df.filter(F.col("_corrupt").isNotNull()).count()
    stray_headers = df.filter(F.col("ride_id") == "ride_id").count()
    null_ride = df.filter(F.col("ride_id").isNull()).count()
    parts = df.rdd.getNumPartitions()

    result = {"generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "hdfs_path": RAW, "total_rows": total, "rows_per_month": per_month,
              "rows_per_file": dict(sorted(per_file.items())), "partitions": parts,
              "corrupt_rows": corrupt, "stray_header_rows": stray_headers, "null_ride_id_rows": null_ride}

    problems = []
    if os.path.exists(LOCAL_REPORT):
        local = json.load(open(LOCAL_REPORT))
        result["local_total_records"] = local["total_records_excl_headers"]
        result["rows_match_local"] = total == local["total_records_excl_headers"]
        for m in MONTHS:
            lm = local["months"][m]["records"]
            if per_month[m] != lm:
                problems.append(f"month {m}: hdfs={per_month[m]} local={lm}")
        if not result["rows_match_local"]:
            problems.append(f"total rows hdfs={total} local={local['total_records_excl_headers']}")
    else:
        problems.append(f"local report not found: {LOCAL_REPORT} (run scripts/validate_raw_data.py first)")
    if corrupt or stray_headers:
        problems.append(f"corrupt={corrupt} stray_headers={stray_headers}")
    result["problems"], result["passed"] = problems, not problems

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(result, open(OUT, "w"), indent=2)
    print(json.dumps({k: v for k, v in result.items() if k != "rows_per_file"}, indent=2))
    spark.stop()
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
