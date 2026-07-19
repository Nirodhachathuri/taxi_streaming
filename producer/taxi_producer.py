import json
import logging
import time
import uuid

import pandas as pd
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s producer %(levelname)s %(message)s")
log = logging.getLogger("producer")

# -------------------------------
# Kafka Configuration
# -------------------------------

KAFKA_BROKER = "localhost:9092"

TOPIC_NAME = "taxi-trips-stream"


producer = KafkaProducer(

    bootstrap_servers=[KAFKA_BROKER],

    value_serializer=lambda value:
        json.dumps(value).encode("utf-8"),

    key_serializer=lambda key:
        key.encode("utf-8"),

    acks="all",

    retries=5
)



# -------------------------------
# Dataset
# -------------------------------

DATA_FILE = (
    "data/yellow_tripdata_2023-01.parquet"
)



# -------------------------------
# Streaming Speed
# -------------------------------

# Change this value:

# 10 events/sec  -> 0.1
# 20 events/sec  -> 0.05
# 50 events/sec  -> 0.02

SLEEP_TIME = 0.05



# -------------------------------
# Convert Row to JSON Event
# -------------------------------

def convert_to_event(row):
    """Convert one dataframe row into a JSON-serializable event.

    FIX: the original version called int(row["payment_type"]) directly.
    NYC TLC data has real NaNs in payment_type (and occasionally
    passenger_count/trip_distance/fare_amount/total_amount) for some trips.
    int(float('nan')) raises ValueError, which - since this function was
    called with no try/except anywhere in the loop - would crash the
    entire producer on the first bad row. Every numeric field is now
    guarded the same way passenger_count already was.
    """

    def safe_int(value, default=None):
        return int(value) if pd.notna(value) else default

    def safe_float(value, default=0.0):
        return float(value) if pd.notna(value) else default

    event = {

        "ride_id": str(uuid.uuid4()),

        "pickup_datetime":
            row["tpep_pickup_datetime"]
            .isoformat(),

        "dropoff_datetime":
            row["tpep_dropoff_datetime"]
            .isoformat(),


        "passenger_count": safe_int(row["passenger_count"], default=0),


        "trip_distance": safe_float(row["trip_distance"]),


        "fare_amount": safe_float(row["fare_amount"]),


        "total_amount": safe_float(row["total_amount"]),


        "payment_type": safe_int(row["payment_type"], default=None),


        "pickup_location": safe_int(row["PULocationID"]),


        "dropoff_location": safe_int(row["DOLocationID"])

    }


    return event



# -------------------------------
# Start Streaming
# -------------------------------

def start_stream():


    print("Loading NYC Taxi dataset...")


    df = pd.read_parquet(DATA_FILE)


    print(
        f"Loaded {len(df):,} taxi trips"
    )


    print(
        f"Streaming to topic: {TOPIC_NAME}"
    )


    count = 0
    skipped = 0


    for _, row in df.iterrows():

        # FIX: a single malformed row (e.g. missing timestamps, which do
        # happen in the raw TLC files) used to have nowhere to go but crash
        # the loop. Now it's logged and skipped so the stream keeps running.
        try:
            event = convert_to_event(row)
        except (KeyError, ValueError, TypeError) as exc:
            skipped += 1
            log.warning("Skipping malformed row: %s", exc)
            continue


        try:
            producer.send(

                TOPIC_NAME,

                key=event["ride_id"],

                value=event

            )
        except Exception as exc:
            skipped += 1
            log.warning("Failed to send event %s: %s", event["ride_id"], exc)
            continue


        count += 1


        if count % 100 == 0:

            producer.flush()

            print(
                f"Sent {count} taxi events (skipped {skipped})"
            )


        # control streaming speed

        time.sleep(SLEEP_TIME)



    producer.flush()


    print(
        f"Streaming completed. sent={count} skipped={skipped}"
    )



# -------------------------------
# Main
# -------------------------------

if __name__ == "__main__":


    try:

        start_stream()


    except KeyboardInterrupt:


        print(
            "Stopping producer..."
        )


        producer.close()