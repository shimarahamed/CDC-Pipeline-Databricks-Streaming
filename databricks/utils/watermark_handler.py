"""
Watermark and late-data utilities shared by the streaming notebooks.

Design decisions (documented because interviewers ask):

1. WATERMARK_DELAY = "10 minutes"
   We tolerate events whose event_timestamp is up to 10 minutes behind the
   max event time Spark has seen. Anything within that window is processed
   normally — including our simulator's deliberately 8-minute-late events.

2. Watermarks only *drop* rows when Spark must hold state (aggregations,
   stream-stream joins, dropDuplicatesWithinWatermark). A plain
   foreachBatch MERGE has no such state, so we additionally TAG events that
   are "late by our own clock" and count them, so late data is *observable*
   even when it isn't dropped.

3. Deduplication uses dropDuplicatesWithinWatermark on event_id: the
   producer retries on failure, Event Hub is at-least-once, so duplicates
   WILL happen. Dedup state is bounded by the same 10-minute watermark.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Single source of truth for the lateness tolerance — used for the Spark
# watermark, the "late" tag, and referenced in the README.
WATERMARK_DELAY = "10 minutes"
WATERMARK_DELAY_SECONDS = 600


def with_watermark(df: DataFrame, event_time_col: str = "event_timestamp") -> DataFrame:
    """Apply the standard pipeline watermark on the event-time column."""
    return df.withWatermark(event_time_col, WATERMARK_DELAY)


def tag_lateness(df: DataFrame,
                 event_time_col: str = "event_timestamp",
                 ingest_time_col: str = "ingested_at") -> DataFrame:
    """
    Add observability columns:
      lateness_seconds — how far event time trails ingestion time
      is_late          — True when the event arrived >60s after it happened
                         (a soft flag for dashboards, NOT a drop condition)
    """
    lateness = F.col(ingest_time_col).cast("long") - F.col(event_time_col).cast("long")
    return (
        df.withColumn("lateness_seconds", F.greatest(lateness, F.lit(0)))
          .withColumn("is_late", F.col("lateness_seconds") > 60)
    )


def deduplicate(df: DataFrame, id_col: str = "event_id") -> DataFrame:
    """
    Drop duplicate events (producer retries / at-least-once delivery).
    State is scoped to the watermark window, so memory stays bounded.
    Requires with_watermark() to have been applied first.
    """
    return df.dropDuplicatesWithinWatermark([id_col])
