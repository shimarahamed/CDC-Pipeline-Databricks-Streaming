# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — MERGE INTO Delta: bronze CDC log → silver current-state tables
# MAGIC
# MAGIC Streams from `cdc.bronze_events` and merges each micro-batch into per-table
# MAGIC silver Delta tables:
# MAGIC
# MAGIC | operation_type | effect on silver |
# MAGIC |---|---|
# MAGIC | INSERT / UPDATE | upsert (insert if new key, update if newer) |
# MAGIC | DELETE | **soft delete**: `is_deleted = true`, row retained |
# MAGIC
# MAGIC Correctness guarantees:
# MAGIC * **Out-of-order safe** — a merge only applies when the incoming
# MAGIC   `event_timestamp` is ≥ the row's `last_event_timestamp`. An 8-minute-late
# MAGIC   UPDATE for a row that was since changed again will NOT clobber newer state.
# MAGIC * **Batch-internal ordering** — a micro-batch can contain several events for
# MAGIC   the same key; we keep only the latest per key before merging (MERGE
# MAGIC   requires unique source keys anyway).
# MAGIC * **Idempotent** — replaying a batch after a crash produces the same result,
# MAGIC   so foreachBatch + checkpoint = effectively exactly-once.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

SECRET_SCOPE = "cdc-pipeline"
STORAGE_ACCOUNT = dbutils.secrets.get(SECRET_SCOPE, "storage-account-name")
CHECKPOINTS = f"abfss://checkpoints@{STORAGE_ACCOUNT}.dfs.core.windows.net"

BRONZE_TABLE = "cdc.bronze_events"

# COMMAND ----------
# MAGIC %md ## Per-table payload schemas + silver DDL

# COMMAND ----------

ORDERS_PAYLOAD_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("status", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("updated_at", TimestampType()),
])

INCIDENTS_PAYLOAD_SCHEMA = StructType([
    StructField("incident_id", StringType()),
    StructField("severity", StringType()),
    StructField("status", StringType()),
    StructField("service", StringType()),
    StructField("assignee", StringType()),
    StructField("updated_at", TimestampType()),
])

TABLE_CONFIG = {
    "orders": {
        "silver_table": "cdc.silver_orders",
        "key": "order_id",
        "payload_schema": ORDERS_PAYLOAD_SCHEMA,
    },
    "incidents": {
        "silver_table": "cdc.silver_incidents",
        "key": "incident_id",
        "payload_schema": INCIDENTS_PAYLOAD_SCHEMA,
    },
}

spark.sql("CREATE DATABASE IF NOT EXISTS cdc")

spark.sql("""
CREATE TABLE IF NOT EXISTS cdc.silver_orders (
    order_id STRING NOT NULL,
    customer_id STRING,
    status STRING,
    amount DOUBLE,
    currency STRING,
    updated_at TIMESTAMP,
    is_deleted BOOLEAN NOT NULL,
    last_event_timestamp TIMESTAMP NOT NULL,
    last_operation STRING NOT NULL
) USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS cdc.silver_incidents (
    incident_id STRING NOT NULL,
    severity STRING,
    status STRING,
    service STRING,
    assignee STRING,
    updated_at TIMESTAMP,
    is_deleted BOOLEAN NOT NULL,
    last_event_timestamp TIMESTAMP NOT NULL,
    last_operation STRING NOT NULL
) USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

# COMMAND ----------
# MAGIC %md ## The merge logic (runs inside foreachBatch)

# COMMAND ----------

def latest_event_per_key(events: DataFrame, key: str) -> DataFrame:
    """
    Collapse a micro-batch to one row per entity key — the event with the
    greatest (event_timestamp, event_id) wins. MERGE requires unique source
    keys; without this, two updates to the same order in one batch would fail.
    """
    from pyspark.sql.window import Window
    w = Window.partitionBy(key).orderBy(
        F.col("event_timestamp").desc(), F.col("event_id").desc()
    )
    return (
        events.withColumn("_rn", F.row_number().over(w))
              .where(F.col("_rn") == 1)
              .drop("_rn")
    )


def merge_table(batch_df: DataFrame, table_name: str) -> None:
    cfg = TABLE_CONFIG[table_name]
    key = cfg["key"]

    events = (
        batch_df
        .where(F.col("source_table") == table_name)
        .withColumn("data", F.from_json("payload", cfg["payload_schema"]))
        .select("data.*", "operation_type", "event_timestamp")  # data.* includes the key
        .where(F.col(key).isNotNull())  # belt-and-braces; ingestion already validated
    )
    if events.isEmpty():
        return

    source = latest_event_per_key(events, key)

    silver = DeltaTable.forName(spark, cfg["silver_table"])
    payload_cols = [f.name for f in cfg["payload_schema"].fields]

    update_set = {c: f"s.{c}" for c in payload_cols}
    update_set.update({
        "is_deleted": "false",
        "last_event_timestamp": "s.event_timestamp",
        "last_operation": "s.operation_type",
    })

    insert_values = {c: f"s.{c}" for c in payload_cols}
    insert_values.update({
        "is_deleted": "CASE WHEN s.operation_type = 'DELETE' THEN true ELSE false END",
        "last_event_timestamp": "s.event_timestamp",
        "last_operation": "s.operation_type",
    })

    (
        silver.alias("t")
        .merge(source.alias("s"), f"t.{key} = s.{key}")
        # Late/out-of-order guard: only apply if this event is not older than
        # what the row already reflects.
        .whenMatchedUpdate(
            condition=(
                "s.event_timestamp >= t.last_event_timestamp "
                "AND s.operation_type = 'DELETE'"
            ),
            set={
                "is_deleted": "true",
                "last_event_timestamp": "s.event_timestamp",
                "last_operation": "'DELETE'",
            },
        )
        .whenMatchedUpdate(
            condition="s.event_timestamp >= t.last_event_timestamp",
            set=update_set,
        )
        .whenNotMatchedInsert(values=insert_values)  # key is part of payload_cols
        .execute()
    )


def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    batch_df.persist()
    try:
        for table_name in TABLE_CONFIG:
            merge_table(batch_df, table_name)
    finally:
        batch_df.unpersist()

# COMMAND ----------
# MAGIC %md ## Start the merge stream

# COMMAND ----------

merge_query = (
    spark.readStream
    .table(BRONZE_TABLE)
    .writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", f"{CHECKPOINTS}/silver_merge")
    .queryName("cdc_silver_merge")
    .trigger(processingTime="30 seconds")
    .start()
)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Why soft deletes?
# MAGIC * Downstream consumers (BI, ML features) can distinguish "never existed"
# MAGIC   from "existed and was removed" — hard deletes destroy that signal.
# MAGIC * A late UPDATE arriving after a DELETE is handled deterministically by the
# MAGIC   timestamp guard instead of resurrecting a phantom row.
# MAGIC * GDPR-style hard erasure is still possible as a separate, audited batch
# MAGIC   job: `DELETE FROM cdc.silver_orders WHERE is_deleted AND ...`.
