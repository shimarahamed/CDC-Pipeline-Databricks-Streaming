"""
CDC event simulator.

Simulates a transactional database emitting change events (INSERT / UPDATE /
DELETE) for two tables — `orders` and `incidents` — and publishes them to
Azure Event Hub as JSON.

Realism features that matter for testing the streaming side:
  * Entities have lifecycles: rows are inserted first, then updated 0-N times,
    and occasionally deleted. UPDATEs never reference a row that was never
    inserted.
  * A configurable fraction of events are published LATE: their
    `event_timestamp` (event time) is several minutes in the past even though
    they arrive now. This exercises the watermark logic downstream.
  * Every event carries a unique `event_id` so the consumer can deduplicate.

Usage:
    export EVENTHUB_CONNECTION_STRING="Endpoint=sb://...;SharedAccessKeyName=producer-send;..."
    export EVENTHUB_NAME="cdc-events"
    pip install azure-eventhub
    python simulate_events.py --events-per-second 20 --late-fraction 0.05

Stop with Ctrl+C.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from azure.eventhub import EventData, EventHubProducerClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("cdc-simulator")

ORDER_STATUSES = ["CREATED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED"]
INCIDENT_STATUSES = ["OPEN", "INVESTIGATING", "MITIGATED", "RESOLVED"]
SEVERITIES = ["P1", "P2", "P3", "P4"]
SERVICES = ["checkout", "payments", "search", "auth", "notifications"]
CURRENCIES = ["EUR", "USD", "GBP"]

# Late events arrive with event_time this far in the past. 8 minutes is chosen
# deliberately: it is INSIDE the 10-minute watermark downstream, so these
# events must still be processed. Bump above 10 to test the drop path.
LATE_EVENT_DELAY = timedelta(minutes=8)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.isoformat(timespec="milliseconds")


class EntityPool:
    """Tracks live entity IDs so UPDATE/DELETE always reference real rows."""

    def __init__(self, max_size: int = 5000):
        self._live: list[str] = []
        self._max_size = max_size

    def add(self, entity_id: str) -> None:
        if len(self._live) < self._max_size:
            self._live.append(entity_id)

    def random_live(self) -> str | None:
        return random.choice(self._live) if self._live else None

    def remove(self, entity_id: str) -> None:
        try:
            self._live.remove(entity_id)
        except ValueError:
            pass

    def __len__(self) -> int:
        return len(self._live)


def choose_operation(pool: EntityPool) -> str:
    """INSERT-heavy when the pool is small, otherwise mostly UPDATEs."""
    if len(pool) < 20:
        return "INSERT"
    return random.choices(["INSERT", "UPDATE", "DELETE"], weights=[30, 60, 10])[0]


def make_order_event(pool: EntityPool, event_time: datetime) -> dict:
    op = choose_operation(pool)
    if op == "INSERT":
        order_id = f"ord-{uuid.uuid4().hex[:12]}"
        pool.add(order_id)
        payload = {
            "order_id": order_id,
            "customer_id": f"cus-{random.randint(1, 2000):05d}",
            "status": "CREATED",
            "amount": round(random.uniform(5, 500), 2),
            "currency": random.choice(CURRENCIES),
            "updated_at": iso(event_time),
        }
    elif op == "UPDATE":
        order_id = pool.random_live()
        payload = {
            "order_id": order_id,
            "customer_id": f"cus-{random.randint(1, 2000):05d}",
            "status": random.choice(ORDER_STATUSES[1:]),
            "amount": round(random.uniform(5, 500), 2),
            "currency": random.choice(CURRENCIES),
            "updated_at": iso(event_time),
        }
    else:  # DELETE — payload only needs the key
        order_id = pool.random_live()
        pool.remove(order_id)
        payload = {"order_id": order_id, "updated_at": iso(event_time)}

    return {
        "event_id": str(uuid.uuid4()),
        "operation_type": op,
        "source_table": "orders",
        "event_timestamp": iso(event_time),
        "payload": payload,
    }


def make_incident_event(pool: EntityPool, event_time: datetime) -> dict:
    op = choose_operation(pool)
    if op == "INSERT":
        incident_id = f"inc-{uuid.uuid4().hex[:12]}"
        pool.add(incident_id)
        payload = {
            "incident_id": incident_id,
            "severity": random.choice(SEVERITIES),
            "status": "OPEN",
            "service": random.choice(SERVICES),
            "assignee": f"eng-{random.randint(1, 50):03d}",
            "updated_at": iso(event_time),
        }
    elif op == "UPDATE":
        incident_id = pool.random_live()
        payload = {
            "incident_id": incident_id,
            "severity": random.choice(SEVERITIES),
            "status": random.choice(INCIDENT_STATUSES[1:]),
            "service": random.choice(SERVICES),
            "assignee": f"eng-{random.randint(1, 50):03d}",
            "updated_at": iso(event_time),
        }
    else:
        incident_id = pool.random_live()
        pool.remove(incident_id)
        payload = {"incident_id": incident_id, "updated_at": iso(event_time)}

    return {
        "event_id": str(uuid.uuid4()),
        "operation_type": op,
        "source_table": "incidents",
        "event_timestamp": iso(event_time),
        "payload": payload,
    }


def run(events_per_second: float, late_fraction: float, batch_size: int) -> None:
    connection_string = os.environ.get("EVENTHUB_CONNECTION_STRING")
    eventhub_name = os.environ.get("EVENTHUB_NAME", "cdc-events")
    if not connection_string:
        log.error("EVENTHUB_CONNECTION_STRING is not set. Export it and retry.")
        sys.exit(1)

    producer = EventHubProducerClient.from_connection_string(
        conn_str=connection_string, eventhub_name=eventhub_name
    )

    orders_pool = EntityPool()
    incidents_pool = EntityPool()
    stop = {"flag": False}

    def handle_sigint(_sig, _frame):
        stop["flag"] = True

    signal.signal(signal.SIGINT, handle_sigint)

    sent_total = 0
    late_total = 0
    log.info(
        "Producing ~%.1f events/s to hub '%s' (late fraction: %.0f%%). Ctrl+C to stop.",
        events_per_second, eventhub_name, late_fraction * 100,
    )

    with producer:
        while not stop["flag"]:
            batch_start = time.monotonic()
            batch = producer.create_batch()

            for _ in range(batch_size):
                is_late = random.random() < late_fraction
                event_time = utc_now() - LATE_EVENT_DELAY if is_late else utc_now()
                if is_late:
                    late_total += 1

                if random.random() < 0.7:
                    event = make_order_event(orders_pool, event_time)
                else:
                    event = make_incident_event(incidents_pool, event_time)

                # Note: we don't pin a partition key per entity. Events for one
                # row may interleave across partitions, but downstream MERGE is
                # guarded by event_timestamp, so cross-partition ordering is
                # not required for correctness.
                batch.add(EventData(json.dumps(event)))

            try:
                producer.send_batch(batch)
                sent_total += batch_size
            except Exception:
                log.exception("Failed to send batch; retrying after 5s")
                time.sleep(5)
                continue

            if sent_total % (batch_size * 10) == 0:
                log.info(
                    "sent=%d late=%d live_orders=%d live_incidents=%d",
                    sent_total, late_total, len(orders_pool), len(incidents_pool),
                )

            # Pace to the target rate
            elapsed = time.monotonic() - batch_start
            target = batch_size / events_per_second
            if elapsed < target:
                time.sleep(target - elapsed)

    log.info("Stopped. Total sent: %d (late: %d)", sent_total, late_total)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulate CDC events into Azure Event Hub")
    parser.add_argument("--events-per-second", type=float, default=20.0)
    parser.add_argument("--late-fraction", type=float, default=0.05,
                        help="Fraction of events whose event_timestamp is 8 minutes old")
    parser.add_argument("--batch-size", type=int, default=20)
    args = parser.parse_args()
    run(args.events_per_second, args.late_fraction, args.batch_size)
