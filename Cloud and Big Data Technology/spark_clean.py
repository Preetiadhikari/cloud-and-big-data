from pyspark.sql import SparkSession
from pyspark.sql.functions import sha2, col, when, substring

# Start local Spark session
spark = SparkSession.builder \
    .appName("SmartwatchSecurityPipeline") \
    .master("local[*]") \
    .getOrCreate()

# 1. Load raw data
df_raw = spark.read.csv("smartwatch_raw.csv", header=True, inferSchema=True)
raw_count = df_raw.count()

# 2. Deduplicate by event_id (drops the 20 injected duplicates)
df_dedup = df_raw.dropDuplicates(["event_id"])
clean_count = df_dedup.count()

# 3. Pseudonymize patient_id with SHA-256 and remove real patient_name
df_anon = df_dedup.withColumn("patient_token", sha2(col("patient_id"), 256)) \
                  .drop("patient_name", "patient_id")

# 4. Single Alert Rule: heart_rate > 120 bpm
df_final = df_anon.withColumn("is_alert", when(col("heart_rate") > 120, 1).otherwise(0)) \
                  .withColumn("event_date", substring(col("timestamp"), 1, 10))

print("\n--- SPARK DEDUPLICATION TEST ---")
print(f"Raw count: {raw_count} | Clean count: {clean_count} | Duplicates removed: {raw_count - clean_count}")

# 5. Save cleaned file cleanly on Windows
df_final.toPandas().to_csv("cleaned_smartwatch.csv", index=False)
print("Saved cleaned_smartwatch.csv successfully!\n")

spark.stop()
