from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("A1-HDFS-Smoke-Test")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

raw_path = "hdfs://namenode:9000/citibike/raw/*/"
df = spark.read.option("header", "true").csv(raw_path)

print("=== Columns ===")
print(df.columns)
print("Column count:", len(df.columns))

print("=== Partitions (mapped from HDFS 128 MB blocks) ===")
print("Partitions:", df.rdd.getNumPartitions())

raw_rows = df.count()
print("=== Raw Rows Loaded ===")
print("Total raw rows:", raw_rows)

stray_headers = df.filter(col("ride_id") == "ride_id").count()
print("Stray header rows:", stray_headers)

print("=== Sample 3 Rows ===")
df.show(3, truncate=False)

spark.stop()
