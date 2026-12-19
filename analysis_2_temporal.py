
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    avg,
    when,
    round as spark_round
)

spark = SparkSession.builder \
    .appName("CityFlow-Analysis-2-Temporal") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

input_path = "hdfs://namenode:8020/cityflow/processed/cityflow_clean"
output_path = "hdfs://namenode:8020/cityflow/analysis/analysis_2"

df = spark.read.parquet(input_path)

def calculate_summary(data, group_column):
    return data.groupBy(group_column).agg(
        count("*").alias("total_observations"),
        spark_round(avg("vehicle_count"), 2).alias("avg_vehicle_count"),
        spark_round(avg("average_speed"), 2).alias("avg_speed"),
        spark_round(avg("average_wait_time"), 2).alias("avg_wait_time"),
        spark_round(
            avg(
                when(
                    df.congestion_level.isin("High", "Severe"),
                    1
                ).otherwise(0)
            ) * 100,
            2
        ).alias("high_congestion_percentage")
    ).orderBy(group_column)

print("\n" + "=" * 65)
print("       CITYFLOW - ANALISIS 2: POLA KEMACETAN TEMPORAL")
print("=" * 65)

# ANALISIS A: Pola berdasarkan jam
print("\n[1] POLA KEMACETAN BERDASARKAN JAM")
print("-" * 65)

hourly = calculate_summary(df, "hour")
hourly.show(24, truncate=False)

hourly.write.mode("overwrite").parquet(
    output_path + "/by_hour"
)

# ANALISIS B: Periode puncak
print("\n[2] PERBANDINGAN BERDASARKAN PEAK PERIOD")
print("-" * 65)

peak = calculate_summary(df, "peak_period")
peak.show(truncate=False)

peak.write.mode("overwrite").parquet(
    output_path + "/by_peak_period"
)

# ANALISIS C: Hari kerja vs akhir pekan
print("\n[3] PERBANDINGAN HARI KERJA DAN AKHIR PEKAN")
print("-" * 65)

weekend = calculate_summary(df, "is_weekend")
weekend.show(truncate=False)

weekend.write.mode("overwrite").parquet(
    output_path + "/by_weekend"
)

print("\n" + "=" * 65)
print("ANALISIS 2 BERHASIL DISELESAIKAN")
print("Lokasi output:", output_path)
print("=" * 65)

spark.stop()
