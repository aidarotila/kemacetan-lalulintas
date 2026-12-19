
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    StringIndexer,
    OneHotEncoder,
    VectorAssembler,
    Imputer
)
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.mllib.evaluation import MulticlassMetrics

# =====================================================
# CITYFLOW - MEMBER 3: MACHINE LEARNING
# Multinomial Logistic Regression
# =====================================================

spark = (
    SparkSession.builder
    .appName("CityFlow-Member3-ML")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. MEMBACA DATA PARQUET DARI HDFS
input_path = "hdfs://namenode:8020/cityflow/processed/cityflow_clean"
df = spark.read.parquet(input_path)

print("=" * 60)
print("CITYFLOW - MACHINE LEARNING")
print("=" * 60)
print("Jumlah data awal:", df.count())

# 2. MENENTUKAN TARGET DAN FITUR
label_col = "congestion_level"

categorical_cols = [
    "city_zone",
    "road_type",
    "peak_period",
    "weather_condition",
    "road_condition",
    "iot_sensor_health"
]

numeric_cols = [
    "latitude",
    "longitude",
    "lanes",
    "speed_limit",
    "vehicle_count",
    "heavy_vehicle_count",
    "motorcycle_count",
    "public_transport_count",
    "traffic_density",
    "queue_length",
    "average_wait_time",
    "hour",
    "day_of_week",
    "is_weekend",
    "is_holiday",
    "rush_hour",
    "temperature",
    "rainfall_mm",
    "visibility_km",
    "air_quality_index",
    "nearby_school",
    "nearby_hospital",
    "nearby_market",
    "construction_activity",
    "parking_occupancy",
    "public_event",
    "accident_reported",
    "traffic_camera_count",
    "signal_cycle_seconds",
    "green_light_duration",
    "emergency_vehicle_detected",
    "traffic_flow_rate",
    "emission_estimate",
    "fuel_waste_estimate"
]

# Kolom yang digunakan saja
df = df.select(
    *categorical_cols,
    *numeric_cols,
    label_col
)

# Menghapus baris tanpa label
df = df.filter(
    col(label_col).isNotNull()
)

# 3. MEMBAGI DATA TRAINING DAN TESTING
train_df, test_df = df.randomSplit(
    [0.8, 0.2],
    seed=42
)

print("Data training:", train_df.count())
print("Data testing :", test_df.count())

# 4. PREPROCESSING FITUR KATEGORIKAL
indexers = [
    StringIndexer(
        inputCol=c,
        outputCol=c + "_idx",
        handleInvalid="keep"
    )
    for c in categorical_cols
]

encoder = OneHotEncoder(
    inputCols=[c + "_idx" for c in categorical_cols],
    outputCols=[c + "_vec" for c in categorical_cols]
)

# 5. MENGISI NILAI KOSONG FITUR NUMERIK
imputer = Imputer(
    inputCols=numeric_cols,
    outputCols=[c + "_imputed" for c in numeric_cols]
)

# 6. MENGUBAH LABEL MENJADI ANGKA
label_indexer = StringIndexer(
    inputCol=label_col,
    outputCol="label",
    handleInvalid="error"
)

# 7. MENGGABUNGKAN SELURUH FITUR
assembler = VectorAssembler(
    inputCols=(
        [c + "_vec" for c in categorical_cols]
        + [c + "_imputed" for c in numeric_cols]
    ),
    outputCol="features",
    handleInvalid="keep"
)

# 8. MODEL MULTINOMIAL LOGISTIC REGRESSION
lr = LogisticRegression(
    featuresCol="features",
    labelCol="label",
    family="multinomial",
    maxIter=50,
    regParam=0.01
)

# 9. MEMBANGUN PIPELINE
pipeline = Pipeline(
    stages=(
        indexers
        + [encoder, imputer, label_indexer, assembler, lr]
    )
)

# 10. MELATIH MODEL
print("\nMemulai training model...")
model = pipeline.fit(train_df)
print("Training selesai!")

print("\nURUTAN LABEL KELAS:")
print(model.stages[8].labels)
# 11. PREDIKSI DATA TESTING
predictions = model.transform(test_df)

print("\nCONTOH HASIL PREDIKSI")
predictions.select(
    label_col,
    "label",
    "prediction",
    "probability"
).show(10, truncate=False)

# 12. EVALUASI MODEL
accuracy_eval = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="accuracy"
)

f1_eval = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="f1"
)

weighted_precision_eval = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="weightedPrecision"
)

weighted_recall_eval = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="weightedRecall"
)

accuracy = accuracy_eval.evaluate(predictions)
weighted_f1 = f1_eval.evaluate(predictions)
weighted_precision = weighted_precision_eval.evaluate(predictions)
weighted_recall = weighted_recall_eval.evaluate(predictions)

print("\nHASIL EVALUASI MODEL")
print("-" * 50)
print(f"Accuracy          : {accuracy:.4f}")
print(f"Weighted Precision: {weighted_precision:.4f}")
print(f"Weighted Recall   : {weighted_recall:.4f}")
print(f"Weighted F1       : {weighted_f1:.4f}")

# 13. MACRO F1
macro_f1_eval = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="f1"
)

# Macro F1 dihitung manual dari F1 setiap kelas
class_metrics = MulticlassMetrics(
    predictions.select("prediction", "label")
    .rdd.map(lambda row: (float(row[0]), float(row[1])))
)

labels = sorted([
    row["label"]
    for row in predictions.select("label").distinct().collect()
])
f1_scores = []

print("\nEVALUASI PER KELAS")
print("-" * 50)

for label in labels:
    precision = class_metrics.precision(label)
    recall = class_metrics.recall(label)
    f1 = class_metrics.fMeasure(label)

    f1_scores.append(f1)

    print(
        f"Kelas {int(label)} | "
        f"Precision: {precision:.4f} | "
        f"Recall: {recall:.4f} | "
        f"F1: {f1:.4f}"
    )

macro_f1 = sum(f1_scores) / len(f1_scores)
print(f"\nMacro F1: {macro_f1:.4f}")

# 14. CONFUSION MATRIX
print("\nCONFUSION MATRIX")
print("-" * 50)
print(class_metrics.confusionMatrix().toArray())

# 15. MENYIMPAN MODEL
model_path = "hdfs://namenode:8020/cityflow/models/logistic_regression"
model.write().overwrite().save(model_path)

print("\nModel tersimpan di:", model_path)
print("=" * 60)
print("PROSES MACHINE LEARNING SELESAI")
print("=" * 60)

spark.stop()
