# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Batch Cleaning, Transformations & Aggregations
# MAGIC Cleans bronze customer activity, builds silver/gold Delta tables with DataFrames and Spark SQL.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "main"
SCHEMA = "customer_activity"
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

try:
    dbutils.fs.ls(BASE)
except Exception:
    BASE = "/FileStore/customer_activity"

DELTA_BRONZE = f"{BASE}/delta/bronze_customer_events"
DELTA_SILVER = f"{BASE}/delta/silver_customer_events"
DELTA_GOLD_CUSTOMER = f"{BASE}/delta/gold_customer_summary"
DELTA_GOLD_HOURLY = f"{BASE}/delta/gold_hourly_engagement"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load bronze

# COMMAND ----------

bronze = spark.read.format("delta").load(DELTA_BRONZE)
print(f"Bronze rows: {bronze.count()}")
display(bronze.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data cleaning & transformations (DataFrames)

# COMMAND ----------

email_re = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"

silver = (
    bronze
    .filter(F.col("is_bot") == False)
    .filter(F.col("event_id").isNotNull() & F.col("customer_id").isNotNull())
    .filter(F.col("event_ts").isNotNull())
    .withColumn(
        "email_clean",
        F.when(F.col("email").rlike(email_re), F.lower(F.col("email"))).otherwise(F.lit(None)),
    )
    .withColumn("event_date", F.to_date("event_ts"))
    .withColumn("event_hour", F.hour("event_ts"))
    .withColumn(
        "is_conversion",
        F.when(F.col("event_type") == "purchase", F.lit(True)).otherwise(F.lit(False)),
    )
    .withColumn(
        "revenue",
        F.when(F.col("event_type") == "purchase", F.coalesce(F.col("amount"), F.lit(0.0)))
        .otherwise(F.lit(0.0)),
    )
    .withColumn(
        "engagement_weight",
        F.when(F.col("event_type") == "purchase", 5)
        .when(F.col("event_type") == "add_to_cart", 3)
        .when(F.col("event_type") == "click", 2)
        .when(F.col("event_type") == "search", 2)
        .when(F.col("event_type") == "page_view", 1)
        .otherwise(0),
    )
    .dropDuplicates(["event_id"])
    .select(
        "event_id",
        "customer_id",
        "event_type",
        "channel",
        "page",
        "product_id",
        "email_clean",
        "event_ts",
        "event_date",
        "event_hour",
        "is_conversion",
        "revenue",
        "engagement_weight",
        "ingest_ts",
    )
)

print(f"Silver rows after cleaning: {silver.count()}")
display(silver.limit(10))

# COMMAND ----------

(
    silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(DELTA_SILVER)
)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.silver_customer_events
USING DELTA
LOCATION '{DELTA_SILVER}'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregations — customer engagement summary (DataFrames)

# COMMAND ----------

w = Window.partitionBy("customer_id").orderBy(F.col("event_ts"))

customer_summary = (
    silver
    .withColumn("prev_event_ts", F.lag("event_ts").over(w))
    .withColumn(
        "minutes_since_prev",
        F.round(
            (F.unix_timestamp("event_ts") - F.unix_timestamp("prev_event_ts")) / 60.0,
            2,
        ),
    )
    .groupBy("customer_id")
    .agg(
        F.count("*").alias("total_events"),
        F.countDistinct("event_date").alias("active_days"),
        F.sum("engagement_weight").alias("engagement_score"),
        F.sum("revenue").alias("total_revenue"),
        F.sum(F.col("is_conversion").cast("int")).alias("purchases"),
        F.min("event_ts").alias("first_seen"),
        F.max("event_ts").alias("last_seen"),
        F.avg("minutes_since_prev").alias("avg_minutes_between_events"),
        F.collect_set("channel").alias("channels_used"),
    )
    .withColumn(
        "engagement_tier",
        F.when(F.col("engagement_score") >= 40, "high")
        .when(F.col("engagement_score") >= 15, "medium")
        .otherwise("low"),
    )
)

(
    customer_summary.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(DELTA_GOLD_CUSTOMER)
)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.gold_customer_summary
USING DELTA
LOCATION '{DELTA_GOLD_CUSTOMER}'
""")

display(customer_summary.orderBy(F.desc("engagement_score")).limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregations — Spark SQL hourly engagement

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW silver_events AS
SELECT * FROM delta.`{DELTA_SILVER}`
""")

hourly = spark.sql("""
SELECT
  event_date,
  event_hour,
  channel,
  event_type,
  COUNT(*) AS event_count,
  COUNT(DISTINCT customer_id) AS unique_customers,
  SUM(revenue) AS revenue,
  SUM(engagement_weight) AS engagement_score
FROM silver_events
GROUP BY event_date, event_hour, channel, event_type
ORDER BY event_date, event_hour
""")

(
    hourly.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(DELTA_GOLD_HOURLY)
)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.gold_hourly_engagement
USING DELTA
LOCATION '{DELTA_GOLD_HOURLY}'
""")

display(hourly.limit(30))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Spark SQL — conversion funnel

# COMMAND ----------

display(spark.sql("""
SELECT
  event_type,
  COUNT(*) AS events,
  COUNT(DISTINCT customer_id) AS customers,
  ROUND(100.0 * COUNT(DISTINCT customer_id)
    / SUM(COUNT(DISTINCT customer_id)) OVER (), 2) AS pct_of_customers
FROM silver_events
WHERE event_type IN ('page_view', 'click', 'add_to_cart', 'purchase')
GROUP BY event_type
ORDER BY
  CASE event_type
    WHEN 'page_view' THEN 1
    WHEN 'click' THEN 2
    WHEN 'add_to_cart' THEN 3
    WHEN 'purchase' THEN 4
  END
"""))
