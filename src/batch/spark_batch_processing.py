import os
import json
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.sql.window import Window

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Spark_Batch_Processing") \
    .getOrCreate()


print("Spark:", spark.version)
print("Master:", spark.sparkContext.master)

schema = StructType([
    StructField("ride_id", StringType(), True),
    StructField("rideable_type", StringType(), True),
    StructField("started_at", StringType(), True),
    StructField("ended_at", StringType(), True),
    StructField("start_station_name", StringType(), True),
    StructField("start_station_id", StringType(), True),
    StructField("end_station_name", StringType(), True),
    StructField("end_station_id", StringType(), True),
    StructField("start_lat", DoubleType(), True),
    StructField("start_lng", DoubleType(), True),
    StructField("end_lat", DoubleType(), True),
    StructField("end_lng", DoubleType(), True),
    StructField("member_casual", StringType(), True),
])

months = [f"2025{month:02d}" for month in range(1, 8)]

hdfs_paths = [
    f"hdfs://namenode:9000/citibike/raw/{month}/*.csv"
    for month in months
]

raw_df = (
    spark.read
    .option("header", True)
    .schema(schema)
    .csv(hdfs_paths)
)

print("Raw rows:", raw_df.count())


spark.conf.set("spark.sql.session.timeZone", "America/New_York")

timestamp_format = "yyyy-MM-dd HH:mm:ss.SSS"

# Repair station IDs before anything else uses them.
# Why: the raw files write some stations in two ways, for example
#     5379.10 and 5379.1    (the trailing zero was lost)
#     5303.06 and 5303.06_  (an extra underscore)
# Spark would treat these as different stations. In task A2 this made the same
# station appear as both a top "drain" and a top "fill" station.
# Doing it here gives every later task (A2, A4, Part C) the same clean IDs.
# No rows are removed, and other IDs (e.g. SYS016, JC072) are not changed.
def clean_station_id(column):
    # 5303.06_ -> 5303.06
    no_underscore = F.regexp_replace(F.col(column), r"^(\d+\.\d+)_+$", "$1")
    # 5379.1 -> 5379.10 (group 1 followed by a zero)
    return F.regexp_replace(no_underscore, r"^(\d+\.\d)$", "$10")


trips = (
    raw_df
    # Use the repaired station IDs from here on (see clean_station_id above).
    .withColumn("start_station_id", clean_station_id("start_station_id"))
    .withColumn("end_station_id", clean_station_id("end_station_id"))
    .withColumn(
        "started_ts",
        F.to_timestamp(F.col("started_at"), timestamp_format)
    )
    .withColumn(
        "ended_ts",
        F.to_timestamp(F.col("ended_at"), timestamp_format)
    )
    .withColumn(
        "duration_min",
        (
            F.col("ended_ts").cast("long")
            - F.col("started_ts").cast("long")
        ) / F.lit(60.0)
    )
    .withColumn(
        "trip_date",
        F.to_date(F.col("started_ts"))
    )
    .withColumn(
        "hour_of_day",
        F.hour(F.col("started_ts"))
    )
)

trips = (
    trips
    .withColumn(
        "day_of_week",
        ((F.dayofweek("started_ts") + F.lit(5)) % F.lit(7)) + F.lit(1)
    )
    .withColumn(
        "is_weekend",
        F.col("day_of_week").isin(6, 7)
    )
)


earth_radius_km = 6371.0

lat1 = F.radians(F.col("start_lat"))
lat2 = F.radians(F.col("end_lat"))
lon1 = F.radians(F.col("start_lng"))
lon2 = F.radians(F.col("end_lng"))

delta_lat = lat2 - lat1
delta_lon = lon2 - lon1

haversine_a = (
    F.pow(F.sin(delta_lat / F.lit(2.0)), 2)
    + F.cos(lat1)
    * F.cos(lat2)
    * F.pow(F.sin(delta_lon / F.lit(2.0)), 2)
)

trips = trips.withColumn(
    "distance_km",
    F.lit(2.0)
    * F.lit(earth_radius_km)
    * F.asin(F.sqrt(F.least(haversine_a, F.lit(1.0))))
)

trips = trips.withColumn(
    "speed_kmh",
    F.when(
        F.col("duration_min") > 0,
        F.col("distance_km") / (F.col("duration_min") / F.lit(60.0))
    )
)

invalid_duration = (
    F.col("started_ts").isNull()
    | F.col("ended_ts").isNull()
    | (F.col("duration_min") < 1)
    | (F.col("duration_min") > 1440)
)

missing_station_id = (
    F.col("start_station_id").isNull()
    | (F.trim(F.col("start_station_id")) == "")
    | F.col("end_station_id").isNull()
    | (F.trim(F.col("end_station_id")) == "")
)

missing_coordinates = (
    F.col("start_lat").isNull()
    | F.col("start_lng").isNull()
    | F.col("end_lat").isNull()
    | F.col("end_lng").isNull()
)

excessive_speed = (
    F.col("speed_kmh").isNotNull()
    & (F.col("speed_kmh") > 40)
)

invalid_duration_matches = trips.filter(invalid_duration).count()
missing_station_id_matches = trips.filter(missing_station_id).count()
missing_coordinates_matches = trips.filter(missing_coordinates).count()
excessive_speed_matches = trips.filter(excessive_speed).count()

cleaned_trips = trips.filter(~invalid_duration)
removed_invalid_duration = trips.count() - cleaned_trips.count()

cleaned_trips = cleaned_trips.filter(~missing_station_id)
removed_missing_station_id = trips.filter(~invalid_duration).count() - cleaned_trips.count()

cleaned_trips = cleaned_trips.filter(~missing_coordinates)
removed_missing_coordinates = (
    trips.filter(~invalid_duration & ~missing_station_id).count()
    - cleaned_trips.count()
)

cleaned_trips = cleaned_trips.filter(~excessive_speed)
removed_excessive_speed = (
    trips.filter(
        ~invalid_duration
        & ~missing_station_id
        & ~missing_coordinates
    ).count()
    - cleaned_trips.count()
)

output_path = "hdfs://namenode:9000/citibike/cleaned/trips"

cleaned_trips.write \
    .mode("overwrite") \
    .partitionBy("trip_date") \
    .parquet(output_path)

verified_trips = spark.read.parquet(output_path)
cleaned_rows = verified_trips.count()

quality_report = {
    "input_root": "hdfs://namenode:9000/citibike/raw",
    "raw_rows": raw_df.count(),
    "cleaned_rows": cleaned_rows,
    "rejected_rows": trips.count() - cleaned_rows,
    "quality_rules": {
        "invalid_duration": {
            "rows_matching_rule": invalid_duration_matches,
            "rows_removed_at_this_step": removed_invalid_duration,
        },
        "missing_station_id": {
            "rows_matching_rule": missing_station_id_matches,
            "rows_removed_at_this_step": removed_missing_station_id,
        },
        "missing_coordinates": {
            "rows_matching_rule": missing_coordinates_matches,
            "rows_removed_at_this_step": removed_missing_coordinates,
        },
        "excessive_speed": {
            "rows_matching_rule": excessive_speed_matches,
            "rows_removed_at_this_step": removed_excessive_speed,
        },
    },
    "rule_order": [
        "invalid_duration",
        "missing_station_id",
        "missing_coordinates",
        "excessive_speed",
    ],
    "thresholds": {
        "min_duration_min": 1.0,
        "max_duration_min": 1440.0,
        "max_speed_kmh": 40.0,
    },
    "timezone": "America/New_York",
    "day_of_week_convention": "Monday=1, Sunday=7",
    "output_path": output_path,
}

report_dir = Path("/opt/project/outputs")
report_dir.mkdir(parents=True, exist_ok=True)
report_path = report_dir / "quality_report.json"
report_path.write_text(json.dumps(quality_report, indent=2), encoding="utf-8")

print(json.dumps(quality_report, indent=2))

verified_trips.select(
    "started_at",
    "ended_at",
    "started_ts",
    "ended_ts",
    "trip_date",
    "duration_min",
    "distance_km",
    "hour_of_day",
    "day_of_week",
    "is_weekend",
    "speed_kmh"
).show(10, truncate=False)

# Build the hourly demand profile by day type and rider segment.
hourly_counts = (
    verified_trips
    .filter(F.col("member_casual").isin("member", "casual"))
    .groupBy("is_weekend", "hour_of_day", "member_casual")
    .agg(F.count(F.lit(1)).alias("trip_count"))
)

hourly_profile = (
    hourly_counts
    .groupBy("is_weekend", "hour_of_day")
    .pivot("member_casual", ["casual", "member"])
    .agg(F.sum("trip_count"))
    .withColumn(
        "casual",
        F.coalesce(F.col("casual"), F.lit(0))
    )
    .withColumn(
        "member",
        F.coalesce(F.col("member"), F.lit(0))
    )
)

hour_skeleton = spark.createDataFrame(
    [(False, hour) for hour in range(24)]
    + [(True, hour) for hour in range(24)],
    ["is_weekend", "hour_of_day"]
)

hourly_profile = (
    hour_skeleton
    .join(hourly_profile, ["is_weekend", "hour_of_day"], "left")
    .fillna(0, subset=["casual", "member"])
    .withColumn(
        "day_type",
        F.when(F.col("is_weekend"), F.lit("Weekend"))
        .otherwise(F.lit("Weekday"))
    )
    .select(
        "day_type",
        "is_weekend",
        "hour_of_day",
        "member",
        "casual"
    )
    .orderBy("is_weekend", "hour_of_day")
)

hourly_profile_output = (
    "hdfs://namenode:9000/citibike/results/hourly_demand_profile"
)
hourly_profile.write \
    .mode("overwrite") \
    .parquet(hourly_profile_output)

peak_window = (
    Window
    .partitionBy("is_weekend", "member_casual")
    .orderBy(F.col("trip_count").desc(), F.col("hour_of_day").asc())
)

hourly_peak_hours = (
    hourly_counts
    .withColumn("peak_rank", F.row_number().over(peak_window))
    .filter(F.col("peak_rank") == 1)
    .withColumn(
        "day_type",
        F.when(F.col("is_weekend"), F.lit("Weekend"))
        .otherwise(F.lit("Weekday"))
    )
    .select(
        "day_type",
        "member_casual",
        F.col("hour_of_day").alias("peak_hour"),
        F.col("trip_count").alias("peak_trip_count")
    )
    .orderBy("day_type", "member_casual")
)

hourly_peak_output = (
    "hdfs://namenode:9000/citibike/results/hourly_demand_peak_hours"
)
hourly_peak_hours.write \
    .mode("overwrite") \
    .parquet(hourly_peak_output)

print("=== Hourly demand profile ===")
hourly_profile.show(48, truncate=False)

print("=== Peak hour for the four weekday/weekend and rider combinations ===")
hourly_peak_hours.show(truncate=False)

profile_csv_dir = Path("/opt/project/outputs/hourly_demand_profile_csv")
peak_csv_dir = Path("/opt/project/outputs/hourly_demand_peak_hours_csv")

hourly_profile.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(str(profile_csv_dir))

hourly_peak_hours.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv(str(peak_csv_dir))

spark.stop()