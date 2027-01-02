"""Task B1 input: export one replay week from the cleaned trips (output of A1).

Selects every trip whose START date (New York time) is in [start-date, end-date)
and writes two CSV folders, each sorted by time:

    <output-dir>/starts/   sorted by started_at (ride_id is the tie-breaker)
    <output-dir>/ends/     sorted by ended_at   (ride_id is the tie-breaker)
    <output-dir>/manifest.json

kafka_producer.py merges the two folders. A trip that starts inside the week keeps
its END event even if it ends after the week, so that every started trip can finish.
This matters for Part C: Spark and Flink must see the same trips.

Time zone: America/New_York, the same as task A1 and A2, so that the day boundaries
match the batch results.

Run inside the spark-master container:
  spark-submit --master spark://spark-master:7077 /opt/project/src/stream/export_replay_week.py \
      --start-date 2025-07-14 --end-date 2025-07-21
"""
import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Same timestamp layout for every event: 2025-07-14T08:00:00.000-04:00
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
COLUMNS = [
    "ride_id", "rideable_type", "member_casual", "started_at", "ended_at",
    "start_station_id", "end_station_id",
]

parser = argparse.ArgumentParser(description="Task B1: export one replay week, sorted by time")
parser.add_argument("--input", default="hdfs://namenode:9000/citibike/cleaned/trips")
parser.add_argument("--output-dir", default="/opt/project/outputs/replay")
parser.add_argument("--start-date", required=True,
                    help="first day of the replay, New York date, YYYY-MM-DD (a Monday)")
parser.add_argument("--end-date", required=True,
                    help="day after the last replay day, YYYY-MM-DD (exclusive)")
args = parser.parse_args()

spark = SparkSession.builder.appName("B1_Export_Replay_Week").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "America/New_York")

trips = spark.read.parquet(args.input)

week = (
    trips
    .filter(
        (F.col("trip_date") >= F.to_date(F.lit(args.start_date)))
        & (F.col("trip_date") < F.to_date(F.lit(args.end_date)))
    )
    .select(
        "ride_id", "rideable_type", "member_casual",
        "started_ts", "ended_ts", "start_station_id", "end_station_id",
        F.date_format("started_ts", TS_FORMAT).alias("started_at"),
        F.date_format("ended_ts", TS_FORMAT).alias("ended_at"),
    )
    # cache(): "week" is read twice (count, then two writes), so keep it in memory.
    .cache()
)

trip_count = week.count()
if trip_count == 0:
    raise SystemExit(f"no trips start between {args.start_date} and {args.end_date}")

out = Path(args.output_dir)
out.mkdir(parents=True, exist_ok=True)

# orderBy then coalesce(1): one output file, in the same time order.
for folder, sort_column in (("starts", "started_ts"), ("ends", "ended_ts")):
    (
        week.orderBy(sort_column, "ride_id")
        .select(*COLUMNS)
        .coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(str(out / folder))
    )

manifest = {
    "replay_start": args.start_date,
    "replay_end_exclusive": args.end_date,
    "timezone": "America/New_York",
    "trips_in_window": trip_count,
    "start_events": trip_count,
    "end_events": trip_count,
    "total_events": 2 * trip_count,
    "columns": COLUMNS,
    "source": args.input,
}
(out / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
print(json.dumps(manifest, indent=2))

spark.stop()
