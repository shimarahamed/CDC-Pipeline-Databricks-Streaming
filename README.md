# Real-Time CDC Pipeline — Azure Event Hub + Databricks Structured Streaming

Capture every database change in real time and stream it into a Delta Lakehouse: inserts, updates, and deletes flow from a simulated transactional source through Azure Event Hub into Databricks, where they are validated, deduplicated, watermarked, and merged into current-state Delta tables — with monitoring wired into Azure Monitor and an alert if processing lag ever exceeds 5 minutes.

```
┌──────────────────┐     ┌──────────────┐     ┌─────────────────────────────────────┐
│ simulate_events  │────▶│ Azure Event  │────▶│ Databricks Structured Streaming     │
│ (CDC producer)   │     │ Hub          │     │                                     │
│ INSERT/UPDATE/   │     │ 4 partitions │     │ 1. validate schema ─▶ quarantine ✗  │
│ DELETE + 5% late │     └──────────────┘     │ 2. watermark 10 min                 │
└──────────────────┘                          │ 3. dedup on event_id                │
                                              │ 4. append ─▶ bronze (Delta)         │
                                              │ 5. foreachBatch MERGE ─▶ silver     │
                                              │    (upserts + soft deletes)         │
                                              └──────────────┬──────────────────────┘
                                                             │ checkpoints in ADLS
                                                             ▼
                                     ┌──────────────────────────────────────────┐
                                     │ Azure Monitor / App Insights             │
                                     │ throughput dashboard + lag > 5 min alert │
                                     └──────────────────────────────────────────┘
```

## Repo layout

```
azure-cdc-streaming/
├── terraform/infrastructure.tf        # Event Hub, ADLS Gen2, Databricks, Monitor alert
├── event-producer/
│   ├── simulate_events.py             # lifecycle-aware CDC generator (5% deliberately late)
│   └── schemas/                       # JSON Schemas for orders + incidents events
├── databricks/
│   ├── notebooks/
│   │   ├── streaming_ingestion.py     # Event Hub → validated bronze + quarantine
│   │   ├── merge_into_delta.py        # bronze → silver via MERGE INTO (foreachBatch)
│   │   └── monitor_stream_health.py   # StreamingQueryListener → Azure Monitor
│   └── utils/watermark_handler.py     # single source of truth for lateness policy
└── README.md
```

## Event contract

Every change event shares one envelope (see `event-producer/schemas/`):

```json
{
  "event_id": "6f1c…",                       // idempotency key
  "operation_type": "UPDATE",                // INSERT | UPDATE | DELETE
  "source_table": "orders",
  "event_timestamp": "2026-07-19T10:41:03.120+00:00",   // commit time in source DB
  "payload": { "order_id": "ord-a1b2…", "status": "SHIPPED", ... }
}
```

`event_timestamp` is **event time** (when the change happened), distinct from ingestion time (when Event Hub received it). Everything interesting about late data lives in that gap.

## Setup

```bash
# 1. Infrastructure
cd terraform
terraform init
terraform apply -var="alert_email=you@example.com"

# 2. Databricks secret scope (values from terraform output)
databricks secrets create-scope cdc-pipeline
databricks secrets put-secret cdc-pipeline eventhub-consumer-connection-string
databricks secrets put-secret cdc-pipeline storage-account-name
databricks secrets put-secret cdc-pipeline appinsights-connection-string

# 3. Start the producer locally
cd ../event-producer
pip install azure-eventhub
export EVENTHUB_CONNECTION_STRING="$(terraform -chdir=../terraform output -raw eventhub_producer_connection_string)"
export EVENTHUB_NAME="cdc-events"
python simulate_events.py --events-per-second 20 --late-fraction 0.05

# 4. In Databricks, run in order (as a Job with 2 tasks or interactively):
#    notebooks/monitor_stream_health.py   (attach listener first)
#    notebooks/streaming_ingestion.py
#    notebooks/merge_into_delta.py
```

Cluster needs `opencensus-ext-azure` installed for the metrics exporter.

## The part interviewers actually ask about: late-arriving data

**Scenario: an event arrives 8 minutes late.** An `UPDATE` to order `ord-123` was committed at `10:00:00` but only reaches Event Hub at `10:08:00` (network partition, producer retry backlog, whatever). What happens?

**It is processed — fully, and correctly.** Step by step:

1. **Watermark check.** The stream carries `withWatermark("event_timestamp", "10 minutes")`. When the event arrives, Spark's watermark is roughly `max(event_time seen) − 10 min ≈ 09:58`. The event's timestamp (`10:00`) is *after* the watermark, so it is inside the tolerance window and flows through validation, dedup, and into bronze like any on-time event.

2. **Lateness is still recorded.** `watermark_handler.tag_lateness` stamps `lateness_seconds ≈ 480` and `is_late = true` on the row. Nothing is dropped, but the dashboard's late-event counter ticks up — late data is *observable*, not invisible.

3. **The MERGE guards against out-of-order damage.** Here's the subtle part: by `10:08`, order `ord-123` may already reflect a *newer* update from `10:05`. The merge condition `s.event_timestamp >= t.last_event_timestamp` means the stale 10:00 event **matches the row but does not overwrite it** — silver keeps the 10:05 state. If no newer change happened, the late update applies normally. Either way the final state equals what the source database shows.

**And an event 11 minutes late?** Now it's behind the watermark. Two different things happen depending on the operator:

- **Stateful operators drop it.** `dropDuplicatesWithinWatermark` has already purged its state for that window, so Spark discards the row there — this is the classic "watermark drops late data" behavior.
- **The design degrades safely anyway.** Even if such an event slipped through to the merge (e.g., if you removed dedup), the timestamp guard still prevents it from overwriting newer state. The failure mode is "one very-late change missing," never "old data clobbers new data."

**Why 10 minutes?** It's a tradeoff: a larger watermark tolerates more delay but forces Spark to hold dedup state longer (memory) and delays any windowed aggregations you add later. 10 minutes comfortably covers realistic producer hiccups (our simulator injects 8-minute-late events on purpose, so the happy path for late data is exercised on every run) while keeping state bounded. The value lives in exactly one place — `watermark_handler.WATERMARK_DELAY` — so changing the policy is a one-line diff.

## Exactly-once semantics after a restart

- The Event Hub reader's offsets, the watermark, and dedup state are all committed to a **checkpoint in ADLS** (`checkpoints/` container), not on the driver. Kill the cluster mid-batch and restart: the stream resumes from the last committed offsets.
- The in-flight batch gets reprocessed (at-least-once at the source), but two layers make that invisible: `dropDuplicatesWithinWatermark(event_id)` removes replayed events in bronze, and the `MERGE` is idempotent — applying the same change twice yields the same silver row.
- Net effect: **effectively exactly-once end to end**, which is the phrase to use in the interview, because true exactly-once delivery doesn't exist — only exactly-once *processing effects*.

## Delete handling: soft deletes

`DELETE` events set `is_deleted = true` instead of removing the row, because:
- analytics can distinguish "cancelled/removed" from "never existed";
- a late `UPDATE` arriving after a `DELETE` is resolved deterministically by the timestamp guard instead of resurrecting a ghost row;
- hard erasure (GDPR) remains available as a separate audited batch job over `WHERE is_deleted`.

Consumers query current state with `WHERE NOT is_deleted`. Both silver tables also enable **Change Data Feed**, so downstream consumers can themselves subscribe to changes — CDC all the way down.

## Monitoring & alerting

`monitor_stream_health.py` attaches a `StreamingQueryListener` that exports per-batch metrics to Application Insights: input rate, processing rate, batch duration, **processing lag** (now − max event time), and watermark lag. Terraform provisions a metric alert that pages when `cdc_processing_lag_seconds` stays above **300 s** — i.e., the "data is more than 5 minutes stale" SLO. The notebook also includes ground-truth SQL over bronze (events/min, late-event counts, operation mix) and a KQL snippet for the Azure dashboard timechart.

## Things I'd add next

- Schema Registry (or Event Hubs schema registry) instead of hand-rolled JSON validation, with contract tests in the producer's CI.
- Autoscaling: watch `cdc_processing_lag_seconds` trend and scale the cluster / raise `maxOffsetsPerTrigger` before the alert fires rather than after.
- DLQ replay tooling: a small job that re-validates quarantined events after a schema fix and injects the salvageable ones back into bronze.
