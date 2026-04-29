from pyspark.sql import SparkSession
import time

test = "xml"

# Initialize Spark session
spark = (
    SparkSession.builder
                .config("spark.driver.memory", "4g")
                .getOrCreate()
)

input("\nSpark session created. Press any key to start XML test...")

# Read test data
df = spark.read.parquet("test_data")
total_start = time.time()

# 1. WRITE TIMER
# Writing as multi-line XML
write_start = time.time()
df.write.format("xml") \
    .option("rootTag", "events") \
    .option("rowTag", "event") \
    .mode("overwrite") \
    .save(f"test_data_{test}")
write_duration = time.time() - write_start

# 2. LOAD + FILTER + TRANSFORM + NOOP TIMER
load_start = time.time()
df = spark.read.format("xml").option("rowTag", "event").load(f"test_data_{test}")

df = df.filter("amount > 50").withColumn("multiplied", df_xml["amount"] * 1.1)

df.write.format("noop").mode("overwrite").save()
load_duration = time.time() - load_start
total_duration = time.time() - total_start

print(f"\n{test} results:")
print(f" - Write: {write_duration:.2f}s")
print(f" - Load+NoOp: {load_duration:.2f}s")
print(f" - Total: {total_duration:.2f}s")