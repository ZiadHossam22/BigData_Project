import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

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

trips = (
    raw_df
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

trips.select(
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