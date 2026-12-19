
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as Fsum, when

spark = SparkSession.builder \
    .appName("CityFlow-Quality-Check") \
    .master("local[2]") \
    .getOrCreate()

path = "hdfs://namenode:8020/cityflow/raw/smart_city_traffic_mobility.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(path)

# 1. Memeriksa dimensi dataset
print("\n=== DIMENSI DATASET ===")
print("Jumlah baris:", df.count())
print("Jumlah kolom:", len(df.columns))

# 2. Memeriksa missing values
print("\n=== MISSING VALUES PER KOLOM ===")

missing_values = df.select([
    Fsum(
        when(
            col(c).isNull() | (col(c).cast("string") == ""),
            1
        ).otherwise(0)
    ).alias(c)
    for c in df.columns
])

missing_values.show(truncate=False)

# 3. Memeriksa data duplikat
print("\n=== PEMERIKSAAN DUPLIKAT ===")

total_rows = df.count()
unique_rows = df.dropDuplicates().count()
duplicate_rows = total_rows - unique_rows

print("Total baris:", total_rows)
print("Baris unik:", unique_rows)
print("Jumlah duplikat:", duplicate_rows)

# 4. Distribusi target congestion_level
print("\n=== DISTRIBUSI CONGESTION LEVEL ===")

df.groupBy("congestion_level") \
    .count() \
    .orderBy("congestion_level") \
    .show()

spark.stop()
