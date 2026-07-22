from pyspark.sql import SparkSession
from pyspark.sql.types import StructField, StructType, IntegerType, StringType
from pyspark.sql.functions import from_json, col, current_timestamp

spark = SparkSession.builder \
    .appName("Streaming_application") \
    .master('local[*]') \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Spark session inititlized.")
print(f"Spark version:{spark.version}")

schema = StructType([
    StructField("message_id", IntegerType(), False),
    StructField("status", StringType(), True)
])

topic = "test-topic"
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka1:29092") \
    .option("startingOffsets", "earliest") \
    .option("subscribe", topic) \
    .load()

parsed_df = kafka_df.selectExpr("CAST(value AS STRING)",
                             "timestamp") \
    .select(
        from_json(col("value"), schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")) \
    .select(
        "data.*",
        "kafka_timestamp"
    )

parsed_df = parsed_df.withColumn(
    "processed_at", current_timestamp()
)
def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/streaming_db") \
        .option("dbtable", "kafka_messages") \
        .option("user", "postgres") \
        .option("password", "postgres") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

#rest of the code
query = parsed_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/checkpoints") \
    .start()

query.awaitTermination()