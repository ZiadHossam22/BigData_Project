"""Task A4: Route Ranking.

A route is a pair (start station -> end station). Direction matters, so
A -> B and B -> A are two different routes. Round trips (A -> A) count as
routes and are marked in the column is_round_trip.

This script answers two questions:
    1. Which 20 routes are the most used overall?
    2. For each of the 50 busiest start stations, which 3 destinations are
       the most popular?

Input : cleaned trips written by task A1 (Parquet), with station IDs already
        repaired there (see clean_station_id in spark_batch_processing.py)
Output: top_routes and top_destinations (Parquet in HDFS + small CSV copies)
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ---------------------------------------------------------------------------
# 1. Parameters: can be changed from the command line during the live demo
# ---------------------------------------------------------------------------
parser = argparse.ArgumentParser(description="Task A4: route ranking")
parser.add_argument("--input", default="hdfs://namenode:9000/citibike/cleaned/trips")
parser.add_argument("--output", default="hdfs://namenode:9000/citibike/results")
parser.add_argument("--csv-output", default="/opt/project/outputs")
parser.add_argument("--top-routes", type=int, default=20,
                    help="how many routes to keep overall")
parser.add_argument("--busiest-stations", type=int, default=50,
                    help="how many start stations to analyse")
parser.add_argument("--top-destinations", type=int, default=3,
                    help="how many destinations to keep per start station")
parser.add_argument("--exclude-round-trips", action="store_true",
                    help="leave out routes that start and end at the same station")
args = parser.parse_args()

spark = SparkSession.builder.appName("A4_Route_Ranking").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

trips = spark.read.parquet(args.input)

# ---------------------------------------------------------------------------
# 2. Count the trips of every route
#    We group by station ID, not by name: a name can be written in more than
#    one way, which would split one station into several.
#    cache() keeps this table, because every step below uses it. Without it,
#    Spark would read and count the 25 million trips again each time.
# ---------------------------------------------------------------------------
route_counts = (
    trips
    .groupBy("start_station_id", "end_station_id")
    .agg(F.count(F.lit(1)).alias("trip_count"))
    .withColumn("is_round_trip",
                F.col("start_station_id") == F.col("end_station_id"))
    .cache()
)

# The routes that take part in the rankings. Round trips are included unless
# the --exclude-round-trips option is used.
ranked_routes = route_counts
if args.exclude_round_trips:
    ranked_routes = route_counts.filter(~F.col("is_round_trip"))

# ---------------------------------------------------------------------------
# 3. One name per station, used only to make the results readable
#    Names come from both ends of the trips. max() picks one name when a
#    station has several, and picks the same one in every run.
# ---------------------------------------------------------------------------
station_names = (
    trips.select(F.col("start_station_id").alias("station_id"),
                 F.col("start_station_name").alias("station_name"))
    .unionByName(
        trips.select(F.col("end_station_id").alias("station_id"),
                     F.col("end_station_name").alias("station_name")))
    .groupBy("station_id")
    .agg(F.max("station_name").alias("station_name"))
)

start_names = station_names.select(
    F.col("station_id").alias("start_station_id"),
    F.col("station_name").alias("start_station_name"))
end_names = station_names.select(
    F.col("station_id").alias("end_station_id"),
    F.col("station_name").alias("end_station_name"))

# ---------------------------------------------------------------------------
# 4. Question 1: the Top N routes overall
#    The two IDs are tie-breakers: routes with the same trip count always come
#    out in the same order.
# ---------------------------------------------------------------------------
route_order = [F.col("trip_count").desc(),
               F.col("start_station_id").asc(),
               F.col("end_station_id").asc()]

top_routes = (
    ranked_routes
    .orderBy(*route_order)
    .limit(args.top_routes)
    # This window has no partitionBy, so all rows go to one task. That is fine
    # here, because limit() has already reduced the table to a few rows.
    .withColumn("route_rank", F.row_number().over(Window.orderBy(*route_order)))
    # Names are added last, so only a few rows need them. A left join keeps a
    # route even if a name is missing.
    .join(start_names, "start_station_id", "left")
    .join(end_names, "end_station_id", "left")
    .select("route_rank", "start_station_id", "end_station_id", "trip_count",
            "is_round_trip", "start_station_name", "end_station_name")
)

# ---------------------------------------------------------------------------
# 5. The N busiest start stations
#    Busiest = most departures. Round trips always count here, because each one
#    is a real departure from the station.
# ---------------------------------------------------------------------------
station_order = [F.col("station_departures").desc(),
                 F.col("start_station_id").asc()]

busiest_stations = (
    route_counts
    .groupBy("start_station_id")
    .agg(F.sum("trip_count").alias("station_departures"))
    .orderBy(*station_order)
    .limit(args.busiest_stations)
    .withColumn("station_rank",
                F.row_number().over(Window.orderBy(*station_order)))
)

# ---------------------------------------------------------------------------
# 6. Question 2: the Top N destinations of each busy station
#    partitionBy("start_station_id") gives every station its own ranking, and
#    row_number() starts again from 1 in each one.
#    Unlike groupBy, a window keeps all the rows and only adds the rank, so we
#    can still see which destination each row is about.
#    row_number() never repeats a rank, so each station gets exactly N rows
#    (rank() could return more when destinations have equal counts).
# ---------------------------------------------------------------------------
destination_window = (
    Window
    .partitionBy("start_station_id")
    .orderBy(F.col("trip_count").desc(), F.col("end_station_id").asc())
)

top_destinations = (
    ranked_routes
    # Keep only routes that leave one of the busy stations. That table is tiny,
    # so broadcast() sends a copy to each executor and avoids a shuffle.
    .join(F.broadcast(busiest_stations), "start_station_id")
    .withColumn("destination_rank", F.row_number().over(destination_window))
    .filter(F.col("destination_rank") <= args.top_destinations)
    .join(start_names, "start_station_id", "left")
    .join(end_names, "end_station_id", "left")
    .select("station_rank", "start_station_id", "destination_rank",
            "end_station_id", "trip_count", "station_departures",
            "is_round_trip", "start_station_name", "end_station_name")
)

# ---------------------------------------------------------------------------
# 7. Save the results: Parquet in HDFS, small CSV copies for the report
#    coalesce(1) writes one file per table, and sortWithinPartitions() puts the
#    rows of that file in ranking order.
# ---------------------------------------------------------------------------
results = [
    ("top_routes", top_routes, ["route_rank"]),
    ("top_destinations", top_destinations, ["station_rank", "destination_rank"]),
]
for name, table, sort_columns in results:
    path = f"{args.output}/{name}"
    (table.coalesce(1).sortWithinPartitions(*sort_columns)
     .write.mode("overwrite").parquet(path))

    # Read the saved table back, so the CSV and the printed tables show exactly
    # what was stored and nothing is calculated twice.
    saved = spark.read.parquet(path)
    (saved.coalesce(1).sortWithinPartitions(*sort_columns)
     .write.mode("overwrite").option("header", True)
     .csv(f"{args.csv_output}/{name}_csv"))

    print(f"=== {name} ===")
    saved.orderBy(*sort_columns).show(saved.count(), truncate=False)

# ---------------------------------------------------------------------------
# 8. Sanity check: every trip belongs to exactly one route, so the counts of
#    all routes must add up to the number of cleaned trips.
# ---------------------------------------------------------------------------
print("=== Totals ===")
route_counts.agg(
    F.count(F.lit(1)).alias("routes"),
    F.sum("trip_count").alias("trips_in_routes"),
    F.sum(F.when(F.col("is_round_trip"), F.col("trip_count")).otherwise(0))
     .alias("round_trips"),
).show()
print("Cleaned trips:", trips.count())

spark.stop()
