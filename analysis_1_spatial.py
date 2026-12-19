
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, sum as spark_sum, round as spark_round
)

# Membuat Spark Session
spark = SparkSession.builder \
    .appName("CityFlow-Analysis-1-Spatial") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Lokasi data
input_path = "hdfs://namenode:8020/cityflow/processed/cityflow_clean"
output_path = "hdfs://namenode:8020/cityflow/analysis/analysis_1"

# Membaca data hasil preprocessing
df = spark.read.parquet(input_path)

# Mengelompokkan data berdasarkan zona kota dan jenis jalan
analysis = df.groupBy(
    "city_zone",
    "road_type"
).agg(
    count("*").alias("total_observations"),
    spark_round(avg("vehicle_count"), 2).alias("avg_vehicle_count"),
    spark_round(avg("average_speed"), 2).alias("avg_speed"),
    spark_round(
        avg(
            col("congestion_level").isin("High", "Severe").cast("double")
        ) * 100,
        2
    ).alias("high_congestion_percentage")
)

# Mengurutkan berdasarkan jumlah observasi
analysis = analysis.orderBy(
    col("total_observations").desc()
)

# Menampilkan hasil
print("\n" + "=" * 75)
print(" CITYFLOW - ANALISIS 1: PROFIL KEMACETAN SPASIAL")
print("=" * 75)

print("\n[HASIL ANALISIS]")
analysis.show(30, truncate=False)

# Menyimpan hasil ke HDFS dalam format Parquet
analysis.write \
    .mode("overwrite") \
    .parquet(output_path)

print("\n[OUTPUT]")
print("Lokasi:", output_path)
print("\nANALISIS 1 BERHASIL DISELESAIKAN")

spark.stop()
