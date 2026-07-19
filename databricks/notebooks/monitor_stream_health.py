# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Stream Health Monitoring → Azure Monitor
# MAGIC
# MAGIC Attaches a `StreamingQueryListener` that, on every micro-batch completion,
# MAGIC pushes to Application Insights (→ Azure Monitor):
# MAGIC
# MAGIC | metric | meaning |
# MAGIC |---|---|
# MAGIC | `cdc_input_rows_per_second`     | arrival rate from Event Hub |
# MAGIC | `cdc_processed_rows_per_second` | how fast we actually process |
# MAGIC | `cdc_batch_duration_ms`         | wall time of the micro-batch |
# MAGIC | `cdc_processing_lag_seconds`    | now − max event time in batch (**alert: > 300s**) |
# MAGIC | `cdc_watermark_lag_seconds`     | now − current watermark |
# MAGIC
# MAGIC The Terraform metric alert `*-lag-over-5min` fires on
# MAGIC `cdc_processing_lag_seconds > 300` (Max over 5 min, evaluated each minute).
# MAGIC
# MAGIC Requires on the cluster: `pip install opencensus-ext-azure`
# MAGIC (or use Databricks' native Azure Monitor integration; this listener is the
# MAGIC portable, dependency-light path).

# COMMAND ----------

import json
import logging
from datetime import datetime, timezone

from pyspark.sql.streaming import StreamingQueryListener

from opencensus.ext.azure import metrics_exporter
from opencensus.stats import aggregation, measure, stats, view

SECRET_SCOPE = "cdc-pipeline"
APPINSIGHTS_CONN = dbutils.secrets.get(SECRET_SCOPE, "appinsights-connection-string")

# COMMAND ----------
# MAGIC %md ## Register custom metrics with the OpenCensus → App Insights exporter

# COMMAND ----------

_stats = stats.stats
view_manager = _stats.view_manager
stats_recorder = _stats.stats_recorder

METRIC_NAMES = [
    "cdc_input_rows_per_second",
    "cdc_processed_rows_per_second",
    "cdc_batch_duration_ms",
    "cdc_processing_lag_seconds",
    "cdc_watermark_lag_seconds",
]

measures = {
    name: measure.MeasureFloat(name, name, "1") for name in METRIC_NAMES
}
for name, m in measures.items():
    view_manager.register_view(
        view.View(name, name, [], m, aggregation.LastValueAggregation())
    )

exporter = metrics_exporter.new_metrics_exporter(
    connection_string=APPINSIGHTS_CONN,
    export_interval=15,  # seconds
)
view_manager.register_exporter(exporter)


def record_metric(name: str, value: float) -> None:
    mmap = stats_recorder.new_measurement_map()
    mmap.measure_float_put(measures[name], value)
    mmap.record()

# COMMAND ----------
# MAGIC %md ## Streaming query listener

# COMMAND ----------

log = logging.getLogger("cdc-monitor")
logging.basicConfig(level=logging.INFO)

MONITORED_QUERIES = {"cdc_bronze_ingestion", "cdc_silver_merge"}


def _parse_iso(ts: str) -> datetime | None:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


class CdcHealthListener(StreamingQueryListener):
    def onQueryStarted(self, event):
        log.info("Stream started: %s (%s)", event.name, event.id)

    def onQueryProgress(self, event):
        p = event.progress
        if p.name not in MONITORED_QUERIES:
            return

        now = datetime.now(timezone.utc)

        record_metric("cdc_input_rows_per_second", float(p.inputRowsPerSecond or 0.0))
        record_metric("cdc_processed_rows_per_second", float(p.processedRowsPerSecond or 0.0))
        record_metric("cdc_batch_duration_ms", float(p.batchDuration or 0))

        # eventTime is populated when a watermark is defined on the stream
        event_time = json.loads(p.json).get("eventTime", {})
        max_event = _parse_iso(event_time.get("max"))
        watermark = _parse_iso(event_time.get("watermark"))

        if max_event is not None:
            lag = max(0.0, (now - max_event).total_seconds())
            record_metric("cdc_processing_lag_seconds", lag)
            if lag > 300:
                log.warning("[%s] processing lag %.0fs exceeds 5-minute SLO", p.name, lag)

        if watermark is not None:
            record_metric("cdc_watermark_lag_seconds",
                          max(0.0, (now - watermark).total_seconds()))

        log.info(
            "[%s] batch=%s in=%.1f/s out=%.1f/s dur=%sms",
            p.name, p.batchId, p.inputRowsPerSecond or 0,
            p.processedRowsPerSecond or 0, p.batchDuration,
        )

    def onQueryTerminated(self, event):
        # Terminations with an exception should page — surface loudly.
        if event.exception:
            log.error("Stream %s TERMINATED WITH ERROR: %s", event.id, event.exception)
        else:
            log.info("Stream %s terminated cleanly", event.id)


listener = CdcHealthListener()
spark.streams.addListener(listener)
print("CDC health listener attached. Metrics export to Application Insights every 15s.")

# COMMAND ----------
# MAGIC %md ## Ad-hoc health queries (for the Databricks/Azure dashboard)

# COMMAND ----------

# Throughput over time from the bronze table itself (ground truth, not sampled)
display(spark.sql("""
    SELECT date_trunc('minute', ingested_at)      AS minute,
           count(*)                               AS events,
           sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_events,
           avg(lateness_seconds)                  AS avg_lateness_s,
           max(lateness_seconds)                  AS max_lateness_s
    FROM cdc.bronze_events
    WHERE ingested_at > current_timestamp() - INTERVAL 1 HOUR
    GROUP BY 1 ORDER BY 1 DESC
"""))

# COMMAND ----------

# Operation mix + quarantine rate — a spike in quarantined events usually
# means a producer-side schema change shipped without warning.
display(spark.sql("""
    SELECT source_table, operation_type, count(*) AS events
    FROM cdc.bronze_events
    WHERE ingested_at > current_timestamp() - INTERVAL 1 HOUR
    GROUP BY 1, 2 ORDER BY 1, 2
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Azure dashboard (KQL against Application Insights)
# MAGIC ```kusto
# MAGIC customMetrics
# MAGIC | where name in ("cdc_input_rows_per_second", "cdc_processed_rows_per_second")
# MAGIC | summarize avg(value) by name, bin(timestamp, 1m)
# MAGIC | render timechart
# MAGIC ```
# MAGIC Pin that chart plus `cdc_processing_lag_seconds` (max, 1m bins) to an Azure
# MAGIC Dashboard; the Terraform alert covers the paging path.
