# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Customer Engagement Visualizations
# MAGIC Notebook charts for engagement tiers, channel mix, and processed event trends.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "main"
SCHEMA = "customer_activity"
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

try:
    dbutils.fs.ls(BASE)
except Exception:
    BASE = "/FileStore/customer_activity"

DELTA_SILVER = f"{BASE}/delta/silver_customer_events"
DELTA_GOLD_CUSTOMER = f"{BASE}/delta/gold_customer_summary"
DELTA_GOLD_HOURLY = f"{BASE}/delta/gold_hourly_engagement"
DELTA_STREAM_HOURLY = f"{BASE}/delta/streaming_hourly_engagement"

# Prefer registered tables when available
def load_delta(table_name: str, path: str):
    try:
        return spark.table(f"{CATALOG}.{SCHEMA}.{table_name}")
    except Exception:
        return spark.read.format("delta").load(path)

silver = load_delta("silver_customer_events", DELTA_SILVER)
customers = load_delta("gold_customer_summary", DELTA_GOLD_CUSTOMER)
hourly = load_delta("gold_hourly_engagement", DELTA_GOLD_HOURLY)

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI snapshot

# COMMAND ----------

kpis = silver.agg(
    F.count("*").alias("total_events"),
    F.countDistinct("customer_id").alias("unique_customers"),
    F.sum("revenue").alias("total_revenue"),
    F.sum(F.col("is_conversion").cast("int")).alias("purchases"),
).withColumn(
    "conversion_rate_pct",
    F.round(100.0 * F.col("purchases") / F.col("unique_customers"), 2),
)

display(kpis)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Engagement tier distribution
# MAGIC Use Databricks bar chart: Plot Options → Keys = `engagement_tier`, Values = `customers`

# COMMAND ----------

tier_dist = (
    customers.groupBy("engagement_tier")
    .agg(F.count("*").alias("customers"), F.sum("total_revenue").alias("revenue"))
    .orderBy(
        F.when(F.col("engagement_tier") == "high", 1)
        .when(F.col("engagement_tier") == "medium", 2)
        .otherwise(3)
    )
)
display(tier_dist)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Daily event trends
# MAGIC Line chart: Keys = `event_date`, Series groupings = `event_type`, Values = `events`

# COMMAND ----------

daily_trends = (
    silver.groupBy("event_date", "event_type")
    .agg(
        F.count("*").alias("events"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.sum("revenue").alias("revenue"),
    )
    .orderBy("event_date", "event_type")
)
display(daily_trends)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Channel engagement mix
# MAGIC Pie / bar: Keys = `channel`, Values = `engagement_score`

# COMMAND ----------

channel_mix = (
    silver.groupBy("channel")
    .agg(
        F.count("*").alias("events"),
        F.sum("engagement_weight").alias("engagement_score"),
        F.sum("revenue").alias("revenue"),
        F.countDistinct("customer_id").alias("customers"),
    )
    .orderBy(F.desc("engagement_score"))
)
display(channel_mix)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Hour-of-day activity heatmap data
# MAGIC Bar chart: Keys = `event_hour`, Values = `events`

# COMMAND ----------

hourly_profile = (
    silver.groupBy("event_hour")
    .agg(
        F.count("*").alias("events"),
        F.countDistinct("customer_id").alias("unique_customers"),
    )
    .orderBy("event_hour")
)
display(hourly_profile)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Top customers by engagement

# COMMAND ----------

display(
    customers
    .orderBy(F.desc("engagement_score"))
    .select(
        "customer_id",
        "engagement_tier",
        "engagement_score",
        "total_events",
        "purchases",
        "total_revenue",
        "active_days",
        "channels_used",
    )
    .limit(25)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming processed-event trends (if notebook 03 was run)

# COMMAND ----------

try:
    stream_hourly = load_delta("streaming_hourly_engagement", DELTA_STREAM_HOURLY)
    stream_trends = (
        stream_hourly.groupBy(F.to_date("window_start").alias("day"), "event_type")
        .agg(F.sum("event_count").alias("events"), F.sum("revenue").alias("revenue"))
        .orderBy("day", "event_type")
    )
    display(stream_trends)
except Exception as e:
    print(f"Streaming gold not available yet — run notebook 03 first. ({e})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL dashboard query — reusable for Databricks SQL / Lakeview

# COMMAND ----------

display(spark.sql(f"""
SELECT
  event_date AS day,
  SUM(CASE WHEN event_type = 'page_view' THEN 1 ELSE 0 END) AS page_views,
  SUM(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) AS clicks,
  SUM(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS add_to_carts,
  SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases,
  ROUND(SUM(revenue), 2) AS revenue
FROM {CATALOG}.{SCHEMA}.silver_customer_events
GROUP BY event_date
ORDER BY day
"""))
