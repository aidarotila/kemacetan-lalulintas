
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    avg,
    when,
    round as spark_round
)

spark = SparkSession.builder \
    .appName("CityFlow-Analysis-3-Weather-Incident") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

input_path = "hdfs://namenode:8020/cityflow/processed/cityflow_clean"
output_path = "hdfs://namenode:8020/cityflow/analysis/analysis_3"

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
                    data["congestion_level"].isin("High", "Severe"),
                    1
                ).otherwise(0)
            ) * 100,
            2
        ).alias("high_congestion_percentage")
    ).orderBy(group_column)


print("\n" + "=" * 70)
print("       CITYFLOW - ANALISIS 3: CUACA DAN INSIDEN")
print("=" * 70)


# ANALISIS A: Pengaruh kondisi cuaca
print("\n[1] ANALISIS BERDASARKAN KONDISI CUACA")
print("-" * 70)

weather = calculate_summary(df, "weather_condition")
weather.show(truncate=False)

weather.write.mode("overwrite").parquet(
    output_path + "/by_weather"
)


# ANALISIS B: Pengaruh laporan kecelakaan
print("\n[2] ANALISIS BERDASARKAN LAPORAN KECELAKAAN")
print("-" * 70)

accident = calculate_summary(df, "accident_reported")
accident.show(truncate=False)

accident.write.mode("overwrite").parquet(
    output_path + "/by_accident"
)


# ANALISIS C: Pengaruh aktivitas konstruksi
print("\n[3] ANALISIS BERDASARKAN AKTIVITAS KONSTRUKSI")
print("-" * 70)

construction = calculate_summary(df, "construction_activity")
construction.show(truncate=False)

construction.write.mode("overwrite").parquet(
    output_path + "/by_construction"
)


print("\n" + "=" * 70)
print("ANALISIS 3 BERHASIL DISELESAIKAN")
print("Lokasi output:", output_path)
print("=" * 70)

spark.stop()
