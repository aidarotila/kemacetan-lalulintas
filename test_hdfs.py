
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CityFlow-HDFS-Test") \
    .master("local[*]") \
    .getOrCreate()

path = "hdfs://namenode:8020/cityflow/raw/smart_city_traffic_mobility.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(path)

print("=== STRUKTUR DATASET ===")
df.printSchema()

print("=== 5 BARIS PERTAMA ===")
df.show(5, truncate=False)

print("=== JUMLAH BARIS ===")
print(df.count())

spark.stop()