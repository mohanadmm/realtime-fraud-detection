"""Kafka producer: replays card transactions in time order, as if they were happening now.

Each CSV row becomes one JSON message on the `transactions` topic. The original column names
are kept, so the Spark job can reuse the Phase 1 cleaning code unchanged.
"""
import csv
import gzip
import json
import os
import time
import uuid

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
DATA_FILE = os.getenv("DATA_FILE", "/data/stream_transactions.csv.gz")
RATE = float(os.getenv("RATE_PER_SEC", "20"))          # messages per second
LOOP = os.getenv("LOOP", "false").lower() == "true"     # start again at the end of the file


def connect():
    for attempt in range(60):
        try:
            return KafkaProducer(bootstrap_servers=BOOTSTRAP,
                                 value_serializer=lambda v: json.dumps(v).encode(),
                                 key_serializer=lambda k: k.encode(),
                                 linger_ms=50)
        except NoBrokersAvailable:
            print(f"Kafka not ready ({attempt + 1}/60), retrying in 2 s", flush=True)
            time.sleep(2)
    raise SystemExit("Kafka is not reachable")


def main():
    producer = connect()
    print(f"Producing to {TOPIC} at {RATE:g} msg/s from {DATA_FILE}", flush=True)
    sent, start = 0, time.time()
    while True:
        with gzip.open(DATA_FILE, "rt", newline="") as fh:
            for row in csv.DictReader(fh):
                row["txn_id"] = str(uuid.uuid4())
                row["sent_at"] = time.time()
                producer.send(TOPIC, key=f'{row["User"]}-{row["Card"]}', value=row)
                sent += 1
                # Pace the stream: message n is due at start + n / RATE
                delay = start + sent / RATE - time.time()
                if delay > 0:
                    time.sleep(delay)
                if sent % 500 == 0:
                    print(f"sent {sent:,} transactions", flush=True)
        if not LOOP:
            break
    producer.flush()
    print(f"Done: {sent:,} transactions sent", flush=True)


if __name__ == "__main__":
    main()
