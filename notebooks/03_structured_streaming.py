# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Structured Streaming (Kafka / Sample Events)
# MAGIC Near real-time customer activity pipeline with checkpointing and Delta Lake sinks.
# MAGIC
# MAGIC - If `KAFKA_BOOTSTRAP` is set, reads from Kafka.
# MAGIC - Otherwise, simulates a Kafka-like stream by reading JSON event files incrementally.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType, BooleanType
)

CATALOG = "main"
SCHEMA = "customer_activity"
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

try:
    dbutils.fs.ls(BASE)
except Exception:
    BASE = "/FileStore/customer_activity"

RAW_EVENTS_PATH = f"{BASE}/events"
DELTA_STREAM = f"{BASE}/delta/streaming_customer_events"
DELTA_STREAM_HOURLY = f"{BASE}/delta/streaming_hourly_engagement"
CHECKPOINT_STREAM = f"{BASE}/checkpoints/kafka_customer_stream"
CHECKPOINT_AGG = f"{BASE}/checkpoints/hourly_engagement"

# Optional Kafka / Event Hubs Kafka endpoint
KAFKA_BOOTSTRAP = ""  # e.g. "your-namespace.servicebus.windows.net:9093"
KAFKA_TOPIC = "customer-activity"
KAFKA_STARTING_OFFSETS = "earliest"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Event schema (matches Kafka JSON payloads)

# COMMAND ----------

event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("page", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("email", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("is_bot", BooleanType(), True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Source: Kafka or file-based Kafka simulation

# COMMAND ----------

use_kafka = bool(KAFKA_BOOTSTRAP and KAFKA_BOOTSTRAP.strip())

if use_kafka:
    print(f"Reading from Kafka topic '{KAFKA_TOPIC}' @ {KAFKA_BOOTSTRAP}")
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), event_schema).alias("e"))
        .select("e.*")
        .withColumn("source", F.lit("kafka"))
        .withColumn("ingest_ts", F.current_timestamp())
    )
else:
    print("Kafka not configured — using JSON file stream as sample Kafka events")
    parsed = (
        spark.readStream
        .schema(event_schema)
        .option("maxFilesPerTrigger", 1)
        .json(RAW_EVENTS_PATH)
        .withColumn("source", F.lit("file_sim_kafka"))
        .withColumn("ingest_ts", F.current_timestamp())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean & enrich in-stream

# COMMAND ----------

email_re = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"

cleaned_stream = (
    parsed
    .filter(F.col("event_id").isNotNull())
    .filter(F.col("customer_id").isNotNull())
    .filter(F.coalesce(F.col("is_bot"), F.lit(False)) == False)
    .withColumn(
        "email_clean",
        F.when(F.col("email").rlike(email_re), F.lower(F.col("email"))).otherwise(F.lit(None)),
    )
    .withColumn("event_date", F.to_date("event_ts"))
    .withColumn("event_hour", F.hour("event_ts"))
    .withColumn(
        "revenue",
        F.when(F.col("event_type") == "purchase", F.coalesce(F.col("amount"), F.lit(0.0)))
        .otherwise(F.lit(0.0)),
    )
    .withColumn(
        "engagement_weight",
        F.when(F.col("event_type") == "purchase", 5)
        .when(F.col("event_type") == "add_to_cart", 3)
        .when(F.col("event_type").isin("click", "search"), 2)
        .when(F.col("event_type") == "page_view", 1)
        .otherwise(0),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sink 1 — Delta Lake with checkpointing (exactly-once semantics)

# COMMAND ----------

# Optional: clear old checkpoints when re-running a full demo
# dbutils.fs.rm(CHECKPOINT_STREAM, True)
# dbutils.fs.rm(CHECKPOINT_AGG, True)

stream_query = (
    cleaned_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_STREAM)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)  # process available data then stop (demo-friendly)
    .start(DELTA_STREAM)
)

stream_query.awaitTermination()
print(f"Streaming events written to Delta: {DELTA_STREAM}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.streaming_customer_events
USING DELTA
LOCATION '{DELTA_STREAM}'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sink 2 — Streaming hourly aggregations (append to gold)

# COMMAND ----------

# Re-read as stream from Delta for continuous-style aggregations
events_for_agg = (
    spark.readStream
    .format("delta")
    .load(DELTA_STREAM)
)

hourly_stream = (
    events_for_agg
    .withWatermark("event_ts", "2 hours")
    .groupBy(
        F.window("event_ts", "1 hour"),
        "channel",
        "event_type",
    )
    .agg(
        F.count("*").alias("event_count"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.sum("revenue").alias("revenue"),
        F.sum("engagement_weight").alias("engagement_score"),
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "channel",
        "event_type",
        "event_count",
        "unique_customers",
        "revenue",
        "engagement_score",
    )
)

agg_query = (
    hourly_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_AGG)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .start(DELTA_STREAM_HOURLY)
)

agg_query.awaitTermination()
print(f"Hourly streaming aggregates: {DELTA_STREAM_HOURLY}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.streaming_hourly_engagement
USING DELTA
LOCATION '{DELTA_STREAM_HOURLY}'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify stream output & checkpoint reliability

# COMMAND ----------

streamed = spark.read.format("delta").load(DELTA_STREAM)
print(f"Total streamed events: {streamed.count()}")
display(
    streamed.groupBy("source", "event_type")
    .count()
    .orderBy(F.desc("count"))
)

hourly_out = spark.read.format("delta").load(DELTA_STREAM_HOURLY)
display(hourly_out.orderBy(F.desc("window_start")).limit(20))

print("Checkpoints:")
print(f"  events  -> {CHECKPOINT_STREAM}")
print(f"  hourly  -> {CHECKPOINT_AGG}")
