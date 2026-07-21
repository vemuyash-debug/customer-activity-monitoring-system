# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Setup & Sample Customer Activity Events
# MAGIC Generates sample customer activity events and writes them for batch and streaming demos.
# MAGIC Run this notebook first in your Azure Databricks workspace.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from datetime import datetime, timedelta
from random import choice, randint, random, seed
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType, TimestampType, BooleanType
)

seed(42)

CATALOG = "main"
SCHEMA = "customer_activity"
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

# Fallback for workspaces without Unity Catalog volumes
try:
    dbutils.fs.ls(BASE)
except Exception:
    BASE = "/FileStore/customer_activity"
    print(f"Using DBFS fallback: {BASE}")

RAW_EVENTS_PATH = f"{BASE}/events"
DELTA_BRONZE = f"{BASE}/delta/bronze_customer_events"

EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase", "search", "logout"]
CHANNELS = ["web", "mobile_ios", "mobile_android", "email"]
PAGES = ["/", "/products", "/cart", "/checkout", "/account", "/search", "/help"]
PRODUCTS = [f"SKU-{i:04d}" for i in range(1, 51)]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create schema (Unity Catalog) if available

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
try:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
except Exception as e:
    print(f"Volume create skipped (ok on DBFS-only workspaces): {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate sample events

# COMMAND ----------

def generate_events(n: int = 5000, days_back: int = 7):
    rows = []
    now = datetime.utcnow()
    for i in range(n):
        event_type = choice(EVENT_TYPES)
        customer_id = f"CUST-{randint(1, 200):04d}"
        channel = choice(CHANNELS)
        ts = now - timedelta(
            days=randint(0, days_back),
            hours=randint(0, 23),
            minutes=randint(0, 59),
            seconds=randint(0, 59),
        )
        amount = round(random() * 250, 2) if event_type == "purchase" else 0.0
        # Inject a few dirty records for the cleaning notebook
        dirty_email = None
        if random() < 0.05:
            dirty_email = "invalid-email"
        elif random() < 0.9:
            dirty_email = f"{customer_id.lower()}@example.com"

        rows.append(
            (
                f"EVT-{i:06d}",
                customer_id,
                event_type,
                channel,
                choice(PAGES),
                choice(PRODUCTS) if event_type in ("click", "add_to_cart", "purchase") else None,
                amount,
                dirty_email,
                ts,
                random() < 0.02,  # is_bot flag noise
            )
        )
    return rows

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("channel", StringType(), False),
    StructField("page", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("email", StringType(), True),
    StructField("event_ts", TimestampType(), False),
    StructField("is_bot", BooleanType(), False),
])

events_df = spark.createDataFrame(generate_events(), schema)
display(events_df.limit(10))
print(f"Generated {events_df.count()} events")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Persist as JSON (Kafka-like payloads) and Delta bronze

# COMMAND ----------

(
    events_df
    .orderBy("event_ts")
    .write
    .mode("overwrite")
    .json(RAW_EVENTS_PATH)
)

(
    events_df
    .withColumn("ingest_ts", F.current_timestamp())
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(DELTA_BRONZE)
)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.bronze_customer_events
USING DELTA
LOCATION '{DELTA_BRONZE}'
""")

print(f"JSON events  -> {RAW_EVENTS_PATH}")
print(f"Delta bronze -> {DELTA_BRONZE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick profile

# COMMAND ----------

display(
    events_df.groupBy("event_type", "channel")
    .count()
    .orderBy(F.desc("count"))
)
