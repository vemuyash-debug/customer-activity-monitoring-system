# Shared paths and settings for the Customer Activity Monitoring System.
# Update CATALOG / SCHEMA if your workspace uses Unity Catalog.

CATALOG = "main"
SCHEMA = "customer_activity"
VOLUME = "raw"

# Base paths (Unity Catalog volume). Fallback DBFS paths work on older workspaces.
BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
DBFS_BASE = "/dbfs/FileStore/customer_activity"

RAW_EVENTS_PATH = f"{BASE_PATH}/events"
DELTA_BRONZE = f"{BASE_PATH}/delta/bronze_customer_events"
DELTA_SILVER = f"{BASE_PATH}/delta/silver_customer_events"
DELTA_GOLD_HOURLY = f"{BASE_PATH}/delta/gold_hourly_engagement"
DELTA_GOLD_CUSTOMER = f"{BASE_PATH}/delta/gold_customer_summary"
CHECKPOINT_STREAM = f"{BASE_PATH}/checkpoints/kafka_customer_stream"
CHECKPOINT_AGG = f"{BASE_PATH}/checkpoints/hourly_engagement"

# Kafka (optional). Leave empty to use the file/rate demo source in the streaming notebook.
KAFKA_BOOTSTRAP = ""  # e.g. "localhost:9092" or Event Hubs Kafka endpoint
KAFKA_TOPIC = "customer-activity"
KAFKA_STARTING_OFFSETS = "earliest"

EVENT_TYPES = [
    "page_view",
    "click",
    "add_to_cart",
    "purchase",
    "search",
    "logout",
]

CHANNELS = ["web", "mobile_ios", "mobile_android", "email"]
