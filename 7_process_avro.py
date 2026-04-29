from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import time

test = "avro"

# Initialize Spark session
# Note: Like Protobuf, Avro requires a dedicated module in Spark 4
spark = (
    SparkSession.builder
                .appName("Bench-Avro")
                .config("spark.driver.memory", "4g")
                .config("spark.jars.packages", "org.apache.spark:spark-avro_2.13:4.1.1")
                .getOrCreate()
)

# Read original test data
df = spark.read.parquet("test_data")

input("\nSpark session created with Avro package. Press Enter to start Avro test...")

total_start = time.time()

# 1. WRITE TIMER
# Avro is a row-based format, usually very fast for writes.
write_start = time.time()
df.write.format("avro").mode("overwrite").save(f"test_data_{test}")
write_duration = time.time() - write_start

# 2. LOAD + FILTER + TRANSFORM + NOOP TIMER
load_start = time.time()
df_read = spark.read.format("avro").load(f"test_data_{test}")

# Standard column access (Avro handles schema automatically)
result = (
    df_read.filter("amount > 50")
           .withColumn("multiplied", F.col("amount") * 1.1)
)

result.write.format("noop").mode("overwrite").save()
load_duration = time.time() - load_start

total_duration = time.time() - total_start

print(f"\n{test} results:")
print(f" - Write: {write_duration:.2f}s")
print(f" - Load+NoOp: {load_duration:.2f}s")
print(f" - Total: {total_duration:.2f}s")