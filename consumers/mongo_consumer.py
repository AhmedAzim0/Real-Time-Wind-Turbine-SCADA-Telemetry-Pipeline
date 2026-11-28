import json
import os
import time
from datetime import datetime, timezone
from confluent_kafka import Consumer, KafkaError
from pymongo import MongoClient, ASCENDING, DESCENDING

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:29092,kafka-2:29092,kafka-3:29092")
MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongo-primary:27017,mongo-worker-1:27017,mongo-worker-2:27017/?replicaSet=rs0",
)
TOPICS = [
    "turbine-101-clean",
    "turbine-102-clean",
    "turbine-103-clean",
    "turbine-1min-agg",
]

mongo_client = MongoClient(MONGO_URI, w="majority")
db = mongo_client["wind_farm"]

telemetry_collection = db["telemetry"]
agg_collection = db["aggregations_1m"]

# Compound indexes for fast dashboard queries
telemetry_collection.create_index([("turbine_id", ASCENDING), ("event_time", DESCENDING)])
telemetry_collection.create_index([("status", ASCENDING)])
agg_collection.create_index([("turbine_id", ASCENDING), ("window_end", DESCENDING)])

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "mongo-archive-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe(TOPICS)


def flush_batches(telemetry_batch, agg_batch):
    inserted_total = 0
    if telemetry_batch:
        telemetry_collection.insert_many(telemetry_batch, ordered=False)
        inserted_total += len(telemetry_batch)
        telemetry_batch.clear()

    if agg_batch:
        agg_collection.insert_many(agg_batch, ordered=False)
        inserted_total += len(agg_batch)
        agg_batch.clear()

    if inserted_total > 0:
        consumer.commit(asynchronous=False)
        print(f"[MongoDB] Committed {inserted_total} documents to rs0", flush=True)


def main():
    print(f"[Mongo Consumer] Listening on {TOPICS} -> rs0 wind_farm", flush=True)
    telemetry_batch = []
    agg_batch = []
    last_flush = time.time()
    BATCH_SIZE = 20
    FLUSH_INTERVAL = 1.0

    try:
        while True:
            msg = consumer.poll(0.2)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"[Kafka Error] {msg.error()}", flush=True)
                else:
                    topic = msg.topic()
                    doc = json.loads(msg.value().decode("utf-8"))
                    doc["ingested_at"] = datetime.now(timezone.utc)

                    if topic == "turbine-1min-agg":
                        agg_batch.append(doc)
                    else:
                        telemetry_batch.append(doc)

            total_buffered = len(telemetry_batch) + len(agg_batch)
            if total_buffered > 0 and (
                total_buffered >= BATCH_SIZE or (time.time() - last_flush) >= FLUSH_INTERVAL
            ):
                flush_batches(telemetry_batch, agg_batch)
                last_flush = time.time()

    except KeyboardInterrupt:
        print("[Mongo Consumer] Shutting down...", flush=True)
    finally:
        flush_batches(telemetry_batch, agg_batch)
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()