from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.protobuf.functions import to_protobuf, from_protobuf
import time
import os

# Settings
test = "protobuf"
descriptor_path = os.path.abspath("events.desc")
message_name = "Event"

spark = (
    SparkSession.builder
                .config("spark.driver.memory", "4g")
                .config("spark.jars.packages", "org.apache.spark:spark-protobuf_2.13:4.1.1")
                .getOrCreate()
)

df = spark.read.parquet("test_data")
input(f"\nSpark session created. Press Enter to start Protobuf test...")

total_start = time.time()

# 1. WRITE TIMER
write_start = time.time()
# Mapping the entire generated schema to the Protobuf 'Event' message
df_proto = df.select(
    to_protobuf(F.struct("*"), message_name, descriptor_path).alias("proto_data")
)

df_proto.write.mode("overwrite").parquet(f"test_data_{test}")
write_duration = time.time() - write_start

# 2. LOAD + FILTER + TRANSFORM
load_start = time.time()
df_read = spark.read.parquet(f"test_data_{test}")

# Deserializing the binary
df_decoded = df_read.withColumn("data", from_protobuf(F.col("proto_data"), message_name, descriptor_path))

# Filtering on the amount column
result = (
    df_decoded.filter("data.amount > 50")
              .withColumn("multiplied", F.col("data.amount") * 1.1)
)

result.write.format("noop").mode("overwrite").save()
load_duration = time.time() - load_start

total_duration = time.time() - total_start

print(f"\n{test} results:")
print(f" - Write: {write_duration:.2f}s")
print(f" - Load+NoOp: {load_duration:.2f}s")
print(f" - Total: {total_duration:.2f}s")