# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Optional Kafka Producer (Sample Events)
# MAGIC Publishes sample customer activity JSON to a Kafka topic so notebook 03 can run in true Kafka mode.
# MAGIC
# MAGIC **Requirements**
# MAGIC - Kafka (or Azure Event Hubs with Kafka protocol) reachable from the cluster
# MAGIC - Cluster library: `org.apache.spark:spark-sql-kafka-0-10_2.12:<spark-version>` (usually preinstalled on Databricks)
# MAGIC - For Event Hubs: set JAAS / SASL options below
# MAGIC
# MAGIC Set `KAFKA_BOOTSTRAP` and run. Skip this notebook if using the file-based Kafka simulation.

# COMMAND ----------

import json
from datetime import datetime, timedelta
from random import choice, randint, random, seed

# pip install kafka-python  (cluster / notebook-scoped library) if not present
try:
    from kafka import KafkaProducer
except ImportError:
    import sys
    import subprocess
    subprocess.check_call([sys.executable, "-m", "pip", "install", "kafka-python", "-q"])
    from kafka import KafkaProducer

seed(7)

KAFKA_BOOTSTRAP = ""  # REQUIRED, e.g. "localhost:9092"
KAFKA_TOPIC = "customer-activity"
NUM_EVENTS = 200

EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase", "search", "logout"]
CHANNELS = ["web", "mobile_ios", "mobile_android", "email"]
PAGES = ["/", "/products", "/cart", "/checkout", "/account", "/search", "/help"]

# COMMAND ----------

if not KAFKA_BOOTSTRAP:
    dbutils.notebook.exit("Set KAFKA_BOOTSTRAP before running this producer notebook.")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
    value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None,
)

now = datetime.utcnow()
sent = 0
for i in range(NUM_EVENTS):
    event_type = choice(EVENT_TYPES)
    customer_id = f"CUST-{randint(1, 200):04d}"
    payload = {
        "event_id": f"KFK-{i:06d}",
        "customer_id": customer_id,
        "event_type": event_type,
        "channel": choice(CHANNELS),
        "page": choice(PAGES),
        "product_id": f"SKU-{randint(1, 50):04d}" if event_type in ("click", "add_to_cart", "purchase") else None,
        "amount": round(random() * 250, 2) if event_type == "purchase" else 0.0,
        "email": f"{customer_id.lower()}@example.com",
        "event_ts": (now - timedelta(seconds=randint(0, 3600))).isoformat(sep=" ", timespec="seconds"),
        "is_bot": False,
    }
    producer.send(KAFKA_TOPIC, key=customer_id, value=payload)
    sent += 1

producer.flush()
producer.close()
print(f"Published {sent} sample events to topic '{KAFKA_TOPIC}'")
