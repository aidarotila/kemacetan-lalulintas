
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

spark = SparkSession.builder \
    .appName("CityFlow-Preprocessing") \
    .master("local[2]") \
    .getOrCreate()

# Mengurangi log Spark agar output lebih ringkas
spark.sparkContext.setLogLevel("ERROR")

input_path = "hdfs://namenode:8020/cityflow/raw/smart_city_traffic_mobility.csv"
output_path = "hdfs://namenode:8020/cityflow/processed/cityflow_clean"

print("\n" + "=" * 55)
print("       CITYFLOW - DATA PREPROCESSING")
print("=" * 55)

# 1. Membaca dataset
df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(input_path)

total_before = df.count()

# 2. Membersihkan spasi pada kolom string
string_columns = [
    field.name for field in df.schema.fields
    if field.dataType.simpleString() == "string"
]

for column_name in string_columns:
    df = df.withColumn(column_name, trim(col(column_name)))

# 3. Menghapus data duplikat
df_clean = df.dropDuplicates()

total_after = df_clean.count()

# 4. Menyimpan hasil preprocessing ke HDFS
df_clean.write \
    .mode("overwrite") \
    .parquet(output_path)

# 5. Menampilkan ringkasan
print("\n[HASIL PREPROCESSING]")
print("-" * 55)
print(f"Jumlah baris sebelum       : {total_before:,}")
print(f"Jumlah baris sesudah       : {total_after:,}")
print(f"Jumlah kolom               : {len(df_clean.columns)}")
print(f"Jumlah duplikat dihapus    : {total_before - total_after:,}")
print(f"Kolom bertipe string       : {len(string_columns)}")

print("\n[PROSES PEMBERSIHAN]")
print("-" * 55)
print("[OK] Pembersihan spasi berlebih")
print("[OK] Penghapusan data duplikat")
print("[OK] Penyimpanan format Parquet")

print("\n[LOKASI OUTPUT]")
print("-" * 55)
print(output_path)

print("\n" + "=" * 55)
print("       PREPROCESSING BERHASIL")
print("=" * 55 + "\n")

spark.stop()
