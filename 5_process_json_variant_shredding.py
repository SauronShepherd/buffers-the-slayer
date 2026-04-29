from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import time

test = "json_variant_shredding"

# Initialize Spark session
spark = (
    SparkSession.builder
                .config("spark.driver.memory", "4g")
                # Forces Spark to store common variant fields as sub-columns
                .config("spark.sql.parquet.v2.shredding.enabled", "true")
                .getOrCreate()
)

input("\nSpark session created. Press any key to start JSON Variant Shredding test...")

# Read test data
df = spark.read.parquet("test_data")
total_start = time.time()

# 1. WRITE TIMER (Convert to Variant then save as Parquet)
write_start = time.time()

# OPTIMIZED: Use to_variant_object directly on the struct
# This bypasses the JSON string 'middleman'
df = df.select(F.to_variant_object(F.struct("*")).alias("data"))

df.write.mode("overwrite").parquet(f"test_data_{test}")
write_duration = time.time() - write_start

# 2. LOAD + FILTER + TRANSFORM + NOOP TIMER
load_start = time.time()
df = spark.read.parquet(f"test_data_{test}")

# Accessing variant fields uses the colon (:) syntax
# 'data:amount' extracts the value without parsing the whole blob
df = (
    df.filter("cast(data:amount as int) > 50")
      .withColumn("multiplied", F.expr("cast(data:amount as double) * 1.1"))
)

df.write.format("noop").mode("overwrite").save()
load_duration = time.time() - load_start
total_duration = time.time() - total_start

print(f"\n{test} results:")
print(f" - Write: {write_duration:.2f}s")
print(f" - Load+NoOp: {load_duration:.2f}s")
print(f" - Total: {total_duration:.2f}s")