"""Task A2: Station Net-Flow (Imbalance) Score.

For every station and every day:
    net_flow = arrivals - departures

Negative net flow -> more bikes leave than arrive ("drain" station).
Positive net flow -> more bikes arrive than leave ("fill" station).

Input : cleaned trips written by task A1 (Parquet)
Output: daily net flow per station, plus the Top N drain and fill stations
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# 1. Parameters: can be changed from the command line during the live demo
# ---------------------------------------------------------------------------
parser = argparse.ArgumentParser(description="Task A2: station net flow")
parser.add_argument("--input", default="hdfs://namenode:9000/citibike/cleaned/trips")
parser.add_argument("--output", default="hdfs://namenode:9000/citibike/results")
parser.add_argument("--csv-output", default="/opt/project/outputs")
parser.add_argument("--top-n", type=int, default=10)
parser.add_argument("--start-date", help="first day to include, YYYY-MM-DD (default: all days)")
parser.add_argument("--end-date", help="last day to include, YYYY-MM-DD (default: all days)")
args = parser.parse_args()

spark = SparkSession.builder.appName("A2_Station_Net_Flow").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Same time zone as task A1, so that "day" means the same thing in both tasks.
spark.conf.set("spark.sql.session.timeZone", "America/New_York")

trips = spark.read.parquet(args.input)

# ---------------------------------------------------------------------------
# 1b. Repair station IDs. The raw files write some stations in two ways:
#         5379.10 and 5379.1    (the trailing zero was lost)
#         5303.06 and 5303.06_  (an extra underscore)
#     Left as is, one station is counted as two: a false "drain" station and
#     a false "fill" station. Other IDs (e.g. SYS016, JC072) are not changed.
# ---------------------------------------------------------------------------
def clean_station_id(column):
    no_underscore = F.regexp_replace(F.col(column), r"^(\d+\.\d+)_+$", "$1")
    return F.regexp_replace(no_underscore, r"^(\d+\.\d)$", "$10")


trips = (
    trips
    .withColumn("start_station_id", clean_station_id("start_station_id"))
    .withColumn("end_station_id", clean_station_id("end_station_id"))
)

# ---------------------------------------------------------------------------
# 2. Departures: one row per (start station, day the trip STARTED)
# ---------------------------------------------------------------------------
departures = (
    trips
    .groupBy(
        F.col("start_station_id").alias("station_id"),
        F.to_date("started_ts").alias("flow_date"),
    )
    .agg(
        F.count(F.lit(1)).alias("departures"),
        # A station's name can vary, so max() keeps one and is repeatable.
        F.max("start_station_name").alias("start_name"),
    )
)

# ---------------------------------------------------------------------------
# 3. Arrivals: one row per (end station, day the trip ENDED)
#    The end date matters: a trip can start before midnight and end after it.
# ---------------------------------------------------------------------------
arrivals = (
    trips
    .groupBy(
        F.col("end_station_id").alias("station_id"),
        F.to_date("ended_ts").alias("flow_date"),
    )
    .agg(
        F.count(F.lit(1)).alias("arrivals"),
        F.max("end_station_name").alias("end_name"),
    )
)

# ---------------------------------------------------------------------------
# 4. Full outer join: keeps station-days that have only departures or only
#    arrivals. An inner join would silently drop them.
# ---------------------------------------------------------------------------
daily_net_flow = (
    departures
    .join(arrivals, ["station_id", "flow_date"], "full_outer")
    # The side with no match is null after the join, which here means 0 trips.
    .fillna(0, subset=["departures", "arrivals"])
    .withColumn("station_name", F.coalesce("start_name", "end_name"))
    .withColumn("net_flow", F.col("arrivals") - F.col("departures"))
    .select("station_id", "station_name", "flow_date",
            "departures", "arrivals", "net_flow")
)

# Optional date range, applied to the day of the departure or arrival.
if args.start_date:
    daily_net_flow = daily_net_flow.filter(
        F.col("flow_date") >= F.to_date(F.lit(args.start_date)))
if args.end_date:
    daily_net_flow = daily_net_flow.filter(
        F.col("flow_date") <= F.to_date(F.lit(args.end_date)))

# Save the daily table, then read it back so the steps below reuse the saved
# result instead of repeating the two aggregations and the join.
daily_path = f"{args.output}/station_net_flow_daily"
daily_net_flow.write.mode("overwrite").parquet(daily_path)
daily_net_flow = spark.read.parquet(daily_path)

# ---------------------------------------------------------------------------
# 5. Average daily net flow per station
#    Averaged over the station's active days (days with at least one departure
#    or arrival), so a station that opened in June is not diluted by the
#    months before it existed.
# ---------------------------------------------------------------------------
station_summary = (
    daily_net_flow
    .groupBy("station_id")
    .agg(
        F.max("station_name").alias("station_name"),
        F.count(F.lit(1)).alias("active_days"),
        F.sum("departures").alias("total_departures"),
        F.sum("arrivals").alias("total_arrivals"),
        F.sum("net_flow").alias("total_net_flow"),
        F.round(F.avg("net_flow"), 3).alias("avg_daily_net_flow"),
    )
)

# ---------------------------------------------------------------------------
# 6. Top N drain (most negative) and Top N fill (most positive) stations
#    station_id is a tie-breaker, so every run returns the same order.
# ---------------------------------------------------------------------------
top_drain = (
    station_summary
    .orderBy(F.col("avg_daily_net_flow").asc(), F.col("station_id").asc())
    .limit(args.top_n)
)
top_fill = (
    station_summary
    .orderBy(F.col("avg_daily_net_flow").desc(), F.col("station_id").asc())
    .limit(args.top_n)
)

# ---------------------------------------------------------------------------
# 7. Save the results: Parquet in HDFS, small CSV copies for the report
# ---------------------------------------------------------------------------
for name, table in [("top_drain_stations", top_drain),
                    ("top_fill_stations", top_fill)]:
    table.coalesce(1).write.mode("overwrite").parquet(f"{args.output}/{name}")
    table.coalesce(1).write.mode("overwrite").option("header", True).csv(
        f"{args.csv_output}/{name}_csv")

# ---------------------------------------------------------------------------
# 8. Sanity check: every trip leaves one station and arrives at one station,
#    so without a date filter both totals equal the number of cleaned trips
#    and the total net flow is 0.
# ---------------------------------------------------------------------------
print("=== Totals ===")
daily_net_flow.agg(
    F.count(F.lit(1)).alias("station_days"),
    F.countDistinct("station_id").alias("stations"),
    F.sum("departures").alias("departures"),
    F.sum("arrivals").alias("arrivals"),
    F.sum("net_flow").alias("net_flow"),
).show()

print(f"=== Top {args.top_n} drain stations ===")
top_drain.show(args.top_n, truncate=False)

print(f"=== Top {args.top_n} fill stations ===")
top_fill.show(args.top_n, truncate=False)

spark.stop()
