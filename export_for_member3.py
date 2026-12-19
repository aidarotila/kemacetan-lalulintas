
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CityFlow-Export-For-Member3") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

source = "hdfs://namenode:8020/cityflow/processed/cityflow_clean"
destination = "file:///opt/output/member3/cityflow_clean"

print("=" * 55)
print("CITYFLOW - EXPORT DATASET UNTUK ANGGOTA 3")
print("=" * 55)

df = spark.read.parquet(source)

print("Jumlah baris  :", df.count())
print("Jumlah kolom  :", len(df.columns))
print("Format        : Parquet")
print("Sumber        :", source)

df.write.mode("overwrite").parquet(destination)

print("\n[OK] Dataset berhasil diekspor!")
print("Lokasi tujuan :", destination)

spark.stop()
