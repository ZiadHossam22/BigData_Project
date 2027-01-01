"""Task A5: Electric vs. Classic Comparison.

For every bike type (electric / classic) and rider segment (member / casual)
this script calculates:
    - the number of trips
    - the mean and median duration
    - the mean distance
    - the 90th percentile of duration (90% of the trips are shorter than this)

Input : cleaned trips written by task A1 (Parquet)
Output: bike_type_comparison, one table with one row per group
        (Parquet in HDFS + a small CSV copy)
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# 1. Parameters: can be changed from the command line during the live demo
# ---------------------------------------------------------------------------
parser = argparse.ArgumentParser(description="Task A5: electric vs. classic")
parser.add_argument("--input", default="hdfs://namenode:9000/citibike/cleaned/trips")
parser.add_argument("--output", default="hdfs://namenode:9000/citibike/results")
parser.add_argument("--csv-output", default="/opt/project/outputs")
parser.add_argument("--percentile", type=float, default=0.9,
                    help="percentile of duration, between 0 and 1 (0.9 = 90th)")
parser.add_argument("--accuracy", type=int, default=10000,
                    help="percentile_approx accuracy: higher is more exact but "
                         "uses more memory")
args = parser.parse_args()

# Stop early with a clear message if someone types 90 instead of 0.9.
if not 0 < args.percentile < 1:
    parser.error("--percentile must be between 0 and 1, for example 0.9")

# The column name follows the parameter: 0.9 -> p90_duration_min
percentile_column = f"p{args.percentile * 100:g}_duration_min".replace(".", "_")

spark = SparkSession.builder.appName("A5_Bike_Type_Comparison").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

trips = spark.read.parquet(args.input)

# ---------------------------------------------------------------------------
# 2. One groupBy on two columns: 2 bike types x 2 rider segments = 4 groups
#    All measures are in the same agg(), so Spark reads the data only once.
# ---------------------------------------------------------------------------
comparison = (
    trips
    .groupBy("rideable_type", "member_casual")
    .agg(
        F.count(F.lit(1)).alias("trip_count"),

        # Mean: the sum divided by the count. A few very long trips can pull
        # it up, because cleaning keeps trips of up to 24 hours.
        F.round(F.avg("duration_min"), 2).alias("mean_duration_min"),

        # Median: the 50th percentile, the trip in the middle. Very long trips
        # hardly change it, so it describes a typical trip better.
        # percentile_approx keeps a small summary of the values instead of all
        # of them, which is much cheaper than an exact percentile.
        F.round(F.percentile_approx("duration_min", 0.5, args.accuracy), 2)
         .alias("median_duration_min"),

        # Distance is a straight line from the start to the end station, so a
        # round trip (same start and end) counts as about 0 km.
        F.round(F.avg("distance_km"), 3).alias("mean_distance_km"),

        # 90th percentile by default: shows how long the longer trips are.
        F.round(F.percentile_approx("duration_min", args.percentile, args.accuracy), 2)
         .alias(percentile_column),
    )
)

# ---------------------------------------------------------------------------
# 3. Save the result: Parquet in HDFS, a small CSV copy for the report
#    The table has only a few rows, so coalesce(1) writes it as one file, and
#    sortWithinPartitions() keeps the rows in a fixed order.
# ---------------------------------------------------------------------------
sort_columns = ["rideable_type", "member_casual"]
path = f"{args.output}/bike_type_comparison"
(comparison.coalesce(1).sortWithinPartitions(*sort_columns)
 .write.mode("overwrite").parquet(path))

# Read the saved table back, so the CSV and the printed table show exactly what
# was stored and the 25 million trips are not processed again.
saved = spark.read.parquet(path)
(saved.coalesce(1).sortWithinPartitions(*sort_columns)
 .write.mode("overwrite").option("header", True)
 .csv(f"{args.csv_output}/bike_type_comparison_csv"))

print("=== Electric vs. classic comparison ===")
saved.orderBy(*sort_columns).show(truncate=False)

# ---------------------------------------------------------------------------
# 4. Sanity check: every trip belongs to exactly one group, so the group counts
#    must add up to the number of cleaned trips.
# ---------------------------------------------------------------------------
print("Trips in all groups:", saved.agg(F.sum("trip_count")).first()[0])
print("Cleaned trips      :", trips.count())

spark.stop()
