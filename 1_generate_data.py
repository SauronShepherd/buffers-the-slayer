from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Initialize Spark session
spark = (
    SparkSession.builder
                .config("spark.driver.memory", "2g")
                .getOrCreate()
)

# Generate 1 Million rows
df = spark.range(0, 25_000_000, numPartitions=spark.sparkContext.defaultParallelism).select(
    F.col("id").cast("string").alias("event_id"),
    F.concat(F.lit("user_"), (F.rand()*1000).cast("int")).alias("user_id"),
    F.expr("uuid()").alias("session_id"),
    F.element_at(F.array(F.lit("click"), F.lit("purchase")), (F.rand()*2+1).cast("int")).alias("event_type"),
    F.current_timestamp().cast("string").alias("ts"),
    F.lit("Device_X").alias("device"),
    F.lit("US").alias("country"),
    (F.rand() * 100).alias("amount"),
    F.struct((F.rand()*10).alias("latency_ms"), F.lit(1).alias("items")).alias("metrics"),
    # Generates a random slice of 0 to 10 tags
    F.slice(F.array([F.lit(f"tag_{i}") for i in range(1, 11)]), 1, (F.rand() * 11).cast("int")).alias("tags")
)

# Write dataset
df.write.mode("overwrite") \
    .option("compression", "gzip") \
    .parquet("test_data")
print("Baseline dataset generated: test_data")
