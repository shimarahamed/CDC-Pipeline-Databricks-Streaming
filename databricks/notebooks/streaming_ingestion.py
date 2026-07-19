# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Streaming Ingestion: Event Hub → validated CDC stream
# MAGIC
# MAGIC Reads raw CDC events from Azure Event Hub, parses + validates them against
# MAGIC an explicit schema, splits valid vs invalid, and writes:
# MAGIC
# MAGIC * **valid events** → bronze Delta table `cdc.bronze_events` (append-only log)
# MAGIC * **invalid events** → quarantine Delta path (never silently dropped)
# MAGIC
# MAGIC The MERGE into silver happens in `merge_into_delta.py`, reading from bronze.
# MAGIC Splitting ingestion and merge keeps each stream single-purpose and lets you
# MAGIC replay silver from bronze without re-reading Event Hub.

# COMMAND ----------

import json

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType, StructField, StructType, TimestampType, DoubleType,
)

# Shared helpers (Repos: utils/ is importable; else %run ../utils/watermark_handler)
import sys
sys.path.append("../utils")
from watermark_handler import with_watermark, tag_lateness, deduplicate  # noqa: E402

# COMMAND ----------
# MAGIC %md ## Configuration — secrets come from a Databricks secret scope, never plaintext

# COMMAND ----------

SECRET_SCOPE = "cdc-pipeline"

EH_CONNECTION_STRING = dbutils.secrets.get(SECRET_SCOPE, "eventhub-consumer-connection-string")
EVENTHUB_NAME = "cdc-events"
CONSUMER_GROUP = "databricks-streaming"

STORAGE_ACCOUNT = dbutils.secrets.get(SECRET_SCOPE, "storage-account-name")
LAKE = f"abfss://delta@{STORAGE_ACCOUNT}.dfs.core.windows.net"
CHECKPOINTS = f"abfss://checkpoints@{STORAGE_ACCOUNT}.dfs.core.windows.net"
QUARANTINE = f"abfss://quarantine@{STORAGE_ACCOUNT}.dfs.core.windows.net"

BRONZE_TABLE = "cdc.bronze_events"
BRONZE_PATH = f"{LAKE}/bronze_events"

spark.sql("CREATE DATABASE IF NOT EXISTS cdc")

# COMMAND ----------
# MAGIC %md ## Explicit event schema
# MAGIC Mirrors `event-producer/schemas/*.json`. We keep `payload` as a JSON string
# MAGIC at bronze (schema-on-read per table at silver), but validate the envelope
# MAGIC and the per-table required keys here.

# COMMAND ----------

ENVELOPE_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("operation_type", StringType(), nullable=False),
    StructField("source_table", StringType(), nullable=False),
    StructField("event_timestamp", TimestampType(), nullable=False),
    StructField("payload", StringType(), nullable=False),  # kept raw at bronze
])

VALID_OPERATIONS = ["INSERT", "UPDATE", "DELETE"]
VALID_TABLES = ["orders", "incidents"]
KEY_COLUMN_BY_TABLE = {"orders": "order_id", "incidents": "incident_id"}

# COMMAND ----------
# MAGIC %md ## Read from Event Hub
# MAGIC Uses the Event Hubs **Kafka surface** (`kafka` source) — built into Databricks
# MAGIC runtimes, no extra library install, and the checkpoint format is the standard
# MAGIC Kafka one.

# COMMAND ----------

EH_NAMESPACE_FQDN = EH_CONNECTION_STRING.split("sb://")[1].split("/")[0]  # e.g. cdcstream-ehns.servicebus.windows.net

kafka_options = {
    "kafka.bootstrap.servers": f"{EH_NAMESPACE_FQDN}:9093",
    "subscribe": EVENTHUB_NAME,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="$ConnectionString" password="{EH_CONNECTION_STRING}";'
    ),
    "kafka.group.id": CONSUMER_GROUP,
    "startingOffsets": "earliest",   # first run only; afterwards the checkpoint wins
    "failOnDataLoss": "false",       # tolerate retention-expired offsets, log instead
    "maxOffsetsPerTrigger": "10000", # backpressure: bound per-batch size
}

raw_stream = (
    spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .load()
    .select(
        F.col("value").cast("string").alias("raw_json"),
        F.col("timestamp").alias("ingested_at"),      # broker arrival time
        F.col("partition"),
        F.col("offset"),
    )
)

# COMMAND ----------
# MAGIC %md ## Parse + validate
# MAGIC An event is **valid** iff:
# MAGIC 1. JSON parses and matches the envelope schema (bad types → nulls → caught below)
# MAGIC 2. `operation_type` ∈ {INSERT, UPDATE, DELETE}
# MAGIC 3. `source_table` ∈ {orders, incidents}
# MAGIC 4. `event_timestamp` parsed successfully
# MAGIC 5. payload contains the table's primary key
# MAGIC Invalid events go to quarantine with the failure reason — never dropped silently.

# COMMAND ----------

parsed = (
    raw_stream
    .withColumn("parsed", F.from_json("raw_json", ENVELOPE_SCHEMA))
    .withColumn("payload_map", F.from_json(F.col("parsed.payload"), "map<string,string>"))
    .withColumn(
        "entity_key",
        F.when(F.col("parsed.source_table") == "orders", F.col("payload_map")["order_id"])
         .when(F.col("parsed.source_table") == "incidents", F.col("payload_map")["incident_id"]),
    )
    .withColumn(
        "validation_error",
        F.when(F.col("parsed").isNull() | F.col("parsed.event_id").isNull(),
               F.lit("UNPARSEABLE_JSON_OR_MISSING_EVENT_ID"))
         .when(~F.col("parsed.operation_type").isin(VALID_OPERATIONS),
               F.lit("INVALID_OPERATION_TYPE"))
         .when(~F.col("parsed.source_table").isin(VALID_TABLES),
               F.lit("UNKNOWN_SOURCE_TABLE"))
         .when(F.col("parsed.event_timestamp").isNull(),
               F.lit("INVALID_TIMESTAMP"))
         .when(F.col("entity_key").isNull(),
               F.lit("MISSING_PRIMARY_KEY_IN_PAYLOAD")),
    )
)

valid = (
    parsed
    .where(F.col("validation_error").isNull())
    .select(
        "parsed.event_id",
        "parsed.operation_type",
        "parsed.source_table",
        "parsed.event_timestamp",
        "parsed.payload",
        "entity_key",
        "ingested_at",
    )
)

invalid = parsed.where(F.col("validation_error").isNotNull()).select(
    "raw_json", "validation_error", "ingested_at", "partition", "offset"
)

# COMMAND ----------
# MAGIC %md ## Watermark, lateness tagging, dedup — then write bronze

# COMMAND ----------

bronze_ready = (
    valid
    .transform(with_watermark)          # 10-minute event-time watermark
    .transform(deduplicate)             # drop producer-retry duplicates by event_id
    .transform(tag_lateness)            # lateness_seconds + is_late for dashboards
)

bronze_query = (
    bronze_ready.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINTS}/bronze_events")   # exactly-once resume point
    .option("mergeSchema", "false")
    .queryName("cdc_bronze_ingestion")
    .trigger(processingTime="10 seconds")
    .toTable(BRONZE_TABLE)
)

quarantine_query = (
    invalid.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINTS}/quarantine")
    .queryName("cdc_quarantine")
    .trigger(processingTime="30 seconds")
    .start(f"{QUARANTINE}/invalid_events")
)

# COMMAND ----------
# MAGIC %md
# MAGIC Both streams now run until the cluster stops. Because checkpoints live in
# MAGIC ADLS (not on the driver), restarting the job resumes from the exact Event
# MAGIC Hub offsets last committed — no gaps, no reprocessing beyond the in-flight
# MAGIC batch, and dedup makes even that batch idempotent.
