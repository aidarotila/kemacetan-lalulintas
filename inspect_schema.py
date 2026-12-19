
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CityFlow-Schema-Inspection") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

path = "hdfs://namenode:8020/cityflow/processed/cityflow_clean"

df = spark.read.parquet(path)

print("\n" + "=" * 60)
print("       CITYFLOW - STRUKTUR DATASET")
print("=" * 60)

df.printSchema()

print("\n[KOLOM UNTUK ANALISIS TEMPORAL]")
print("-" * 60)

temporal_columns = [
    "hour",
    "peak_period",
    "rush_hour",
    "is_weekend",
    "average_wait_time"
]

for column_name in temporal_columns:
    if column_name in df.columns:
        print(f"{column_name}: tersedia")
    else:
        print(f"{column_name}: tidak ditemukan")

print("=" * 60)

spark.stop()
