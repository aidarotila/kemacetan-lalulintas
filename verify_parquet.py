
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CityFlow-Parquet-Verification") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

path = "hdfs://namenode:8020/cityflow/processed/cityflow_clean"

# Membaca hasil preprocessing dalam format Parquet
df = spark.read.parquet(path)

print("\n" + "=" * 50)
print("       CITYFLOW - PARQUET VERIFICATION")
print("=" * 50)

print("\n[INFORMASI DATA]")
print("-" * 50)
print(f"Jumlah baris : {df.count():,}")
print(f"Jumlah kolom : {len(df.columns)}")

print("\n[CONTOH DATA]")
print("-" * 50)
df.select(
    "city_zone",
    "road_type",
    "vehicle_count",
    "average_speed",
    "congestion_level"
).show(5, truncate=False)

print("=" * 50)
print("       PARQUET BERHASIL DIBACA")
print("=" * 50 + "\n")

spark.stop()
