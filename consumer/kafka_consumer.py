import json
import logging
import time
from collections import deque
from datetime import datetime, timedelta, timezone

from kafka import KafkaConsumer

import psycopg2
import psycopg2.extras

from prometheus_client import start_http_server, Counter, Gauge

logging.basicConfig(level=logging.INFO, format="%(asctime)s consumer %(levelname)s %(message)s")
log = logging.getLogger("consumer")


# --------------------------------
# Kafka Configuration
# --------------------------------

TOPIC_NAME = "taxi-trips-stream"

WINDOW_SIZE = timedelta(minutes=5)
BATCH_MAX_SIZE = 100
BATCH_MAX_INTERVAL_SECONDS = 2.0


def json_deserializer(value):
    return json.loads(value.decode("utf-8"))


consumer = KafkaConsumer(

    TOPIC_NAME,

    bootstrap_servers=[
        "localhost:9092"
    ],

    group_id="taxi-consumer-group",

    auto_offset_reset="earliest",

    # FIX: was True. Auto-commit fires on its own timer regardless of
    # whether the DB write succeeded. If the process died after an
    # auto-commit but before conn.commit(), that event was gone for good -
    # never redelivered, never stored. We now commit manually, only after
    # a batch has been durably written (see flush_batch below).
    enable_auto_commit=False,

    value_deserializer=json_deserializer

)



# --------------------------------
# PostgreSQL Connection
# --------------------------------

conn = psycopg2.connect(

    host="localhost",

    database="taxi",

    user="postgres",

    password="postgres"

)

conn.autocommit = False


# --------------------------------
# Prometheus Metrics
# --------------------------------

events_received = Counter("taxi_events_received_total", "Total taxi ride events received")
events_processed = Counter("taxi_events_processed_total", "Successfully stored taxi ride events")
events_failed = Counter("taxi_events_failed_total", "Events that failed validation/storage")

window_trips = Gauge("taxi_window_trips", "Trips in current 5 minute window")
window_revenue = Gauge("taxi_window_revenue", "Revenue (total_amount) in current window")

consumer_lag = Gauge(
    "taxi_consumer_lag",
    "Consumer lag (messages behind the partition's high watermark)",
    ["partition"],
)


# --------------------------------
# Validate + Normalize Event
#
# FIX: the original store_event() reached into
# event["pickup_location"]["latitude"] / ["longitude"], treating
# pickup_location/dropoff_location as nested objects. The producer actually
# sends them as plain integers (NYC TLC zone IDs - PULocationID/
# DOLocationID). That line would raise TypeError on the very first message.
# It also read event["driver_id"], which the producer never sends at all
# (KeyError). Both are corrected below to match what the producer actually
# emits; dropoff_datetime and total_amount are now captured too, since the
# producer sends them but the original code silently dropped them.
# --------------------------------

def parse_event(raw: dict) -> dict:
    return {
        "ride_id": raw["ride_id"],
        "pickup_datetime": datetime.fromisoformat(raw["pickup_datetime"]),
        "dropoff_datetime": datetime.fromisoformat(raw["dropoff_datetime"]) if raw.get("dropoff_datetime") else None,
        "passenger_count": raw.get("passenger_count"),
        "trip_distance": float(raw["trip_distance"]),
        "fare_amount": float(raw["fare_amount"]),
        "total_amount": float(raw["total_amount"]),
        "payment_type": raw.get("payment_type"),
        "pickup_location": raw.get("pickup_location"),
        "dropoff_location": raw.get("dropoff_location"),
    }


# --------------------------------
# Sliding Window State
#
# FIX: total_trips/total_revenue were plain Python globals that only ever
# grew - an all-time cumulative counter, not a sliding window, and it reset
# to zero on every consumer restart with no persistence anywhere. This
# deque-based window only counts events from the last WINDOW_SIZE and is
# upserted into taxi_stream.window_metrics so it survives restarts.
# --------------------------------

class WindowState:
    def __init__(self):
        self.events = deque()  # (pickup_datetime, total_amount)

    def add(self, pickup_dt, amount):
        self.events.append((pickup_dt, amount))

    def evict_expired(self, now):
        cutoff = now - WINDOW_SIZE
        while self.events and self.events[0][0] < cutoff:
            self.events.popleft()

    def snapshot(self):
        trips = len(self.events)
        revenue = sum(e[1] for e in self.events)
        return trips, revenue


window = WindowState()


# --------------------------------
# Batched Store
#
# FIX: original code ran one INSERT + one conn.commit() per message. That
# couples Kafka consumption speed directly to Postgres write latency and
# won't hold up under load. Events are now buffered and flushed as a single
# batch, either every BATCH_MAX_SIZE events or every
# BATCH_MAX_INTERVAL_SECONDS, whichever comes first.
# --------------------------------

def flush_batch(buffer, watermark) -> bool:
    if not buffer:
        return True

    cursor = conn.cursor()
    try:
        psycopg2.extras.execute_values(
            cursor,
            """
            INSERT INTO taxi_stream.raw_taxi_events
                (ride_id, pickup_datetime, dropoff_datetime, passenger_count,
                 trip_distance, fare_amount, total_amount, payment_type,
                 pickup_location, dropoff_location)
            VALUES %s
            ON CONFLICT (ride_id) DO NOTHING
            """,
            [
                (
                    e["ride_id"], e["pickup_datetime"], e["dropoff_datetime"],
                    e["passenger_count"], e["trip_distance"], e["fare_amount"],
                    e["total_amount"], e["payment_type"], e["pickup_location"],
                    e["dropoff_location"],
                )
                for e in buffer
            ],
        )

        trips, revenue = window.snapshot()
        cursor.execute(
            """
            INSERT INTO taxi_stream.window_metrics
                (window_start, window_end, total_trips, total_revenue)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (window_start) DO UPDATE SET
                window_end = EXCLUDED.window_end,
                total_trips = EXCLUDED.total_trips,
                total_revenue = EXCLUDED.total_revenue,
                updated_at = now()
            """,
            (watermark - WINDOW_SIZE, watermark, trips, revenue),
        )

        conn.commit()
        window_trips.set(trips)
        window_revenue.set(revenue)
        return True

    except psycopg2.Error:
        log.exception("DB write failed for batch of %d events; rolling back", len(buffer))
        conn.rollback()
        return False
    finally:
        cursor.close()


def refresh_consumer_lag():
    try:
        assignment = consumer.assignment()
        if not assignment:
            return
        end_offsets = consumer.end_offsets(assignment)
        for tp in assignment:
            position = consumer.position(tp)
            lag = max(end_offsets.get(tp, position) - position, 0)
            consumer_lag.labels(partition=str(tp.partition)).set(lag)
    except Exception:
        log.exception("Failed to refresh consumer lag")


# --------------------------------
# Start Consumer
# --------------------------------

start_http_server(8000)
log.info("Prometheus metrics running on :8000")
log.info("Consumer started...")

buffer = []
last_flush = time.time()
last_lag_check = time.time()

try:
    for message in consumer:

        events_received.inc()
        raw_event = message.value

        try:
            event = parse_event(raw_event)
        except (KeyError, ValueError, TypeError) as exc:
            events_failed.inc()
            log.warning("Skipping malformed event at offset %s: %s", message.offset, exc)
            continue

        log.info("Received: %s", event["ride_id"])

        now = event["pickup_datetime"]
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

        window.add(now, event["total_amount"])
        window.evict_expired(now)
        buffer.append(event)

        elapsed = time.time() - last_flush
        if len(buffer) >= BATCH_MAX_SIZE or elapsed >= BATCH_MAX_INTERVAL_SECONDS:
            if flush_batch(buffer, now):
                consumer.commit()  # only commit offsets after a durable write
                events_processed.inc(len(buffer))
                buffer = []
            else:
                time.sleep(1)  # backpressure: let the sink recover before retrying
            last_flush = time.time()

        if time.time() - last_lag_check >= 5:
            refresh_consumer_lag()
            last_lag_check = time.time()

except KeyboardInterrupt:
    log.info("Stopping consumer...")

finally:
    log.info("Flushing final batch...")
    if buffer:
        watermark = buffer[-1]["pickup_datetime"]
        if watermark.tzinfo is None:
            watermark = watermark.replace(tzinfo=timezone.utc)
        if flush_batch(buffer, watermark):
            consumer.commit()
    consumer.close()
    conn.close()
    log.info("Shutdown complete")