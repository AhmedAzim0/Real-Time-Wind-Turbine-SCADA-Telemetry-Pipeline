import json
import os
import redis
from confluent_kafka import Consumer, KafkaError

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:29092,kafka-2:29092,kafka-3:29092")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
TOPICS = ["turbine-101-clean", "turbine-102-clean", "turbine-103-clean", "turbine-1min-agg"]

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "redis-realtime-group",
    "auto.offset.reset": "latest",
    "enable.auto.commit": True,
})
consumer.subscribe(TOPICS)


def process_message(topic: str, raw_value: str):
    record = json.loads(raw_value)
    turbine_id = record.get("turbine_id", "UNKNOWN")
    pipe = r.pipeline()

    if topic == "turbine-1min-agg":
        pipe.set(f"turbine:{turbine_id}:agg_latest", raw_value)
        pipe.lpush(f"turbine:{turbine_id}:agg_recent", raw_value)
        pipe.ltrim(f"turbine:{turbine_id}:agg_recent", 0, 59)
    else:
        pipe.set(f"turbine:{turbine_id}:latest", raw_value)
        pipe.lpush(f"turbine:{turbine_id}:recent", raw_value)
        pipe.ltrim(f"turbine:{turbine_id}:recent", 0, 199)
        pipe.publish("turbine:live", raw_value)

    pipe.execute()


def main():
    print(f"[Redis Consumer] Listening on {TOPICS} -> {REDIS_HOST}:{REDIS_PORT}", flush=True)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[Kafka Error] {msg.error()}", flush=True)
                continue

            process_message(msg.topic(), msg.value().decode("utf-8"))
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()