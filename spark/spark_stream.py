from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

schema = StructType([
    StructField("user_id", IntegerType()),
    StructField("page", StringType()),
    StructField("time_spent", IntegerType()),
    StructField("location", StringType()),
    StructField("device", StringType()),
    StructField("timestamp", StringType()),
])

spark = SparkSession.builder \
    .appName("UserActivityStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

hconf = spark.sparkContext._jsc.hadoopConfiguration()
hconf.set("fs.s3a.endpoint", "http://localhost:9000")
hconf.set("fs.s3a.access.key", "minioadmin")
hconf.set("fs.s3a.secret.key", "minioadmin")
hconf.set("fs.s3a.path.style.access", "true")
hconf.set("fs.s3a.connection.ssl.enabled", "false")
hconf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "user_activity") \
    .option("startingOffsets", "latest") \
    .load()

json_df = kafka_df \
    .selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("event_time", to_timestamp("timestamp"))

json_df_with_watermark = json_df.withWatermark("event_time", "10 minutes")

popular_pages = json_df_with_watermark \
    .groupBy(
        window(col("event_time"), "30 seconds"),
        col("page")
    ).agg(
        count("*").alias("page_views"),
        round(avg("time_spent"), 2).alias("avg_time_spent")
    )

console_query = popular_pages.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

query = popular_pages.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "s3a://user-activity/output/popular_pages") \
    .option("checkpointLocation", "/tmp/spark-checkpoint") \
    .trigger(processingTime="10 seconds") \
    .start()

print("Streaming ACTIVE!")
print("Spark UI: http://localhost:4040")

console_query.stop()
query.awaitTermination(60)
query.stop()
spark.stop()
