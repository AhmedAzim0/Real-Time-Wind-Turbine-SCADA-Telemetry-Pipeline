import json
import os
import time
import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_BROKER = os.getenv("MQTT_BROKER", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:29092,kafka-2:29092,kafka-3:29092")

# Map MQTT topics to your 3 Kafka raw topics
TOPIC_MAP = {
    "wind/turbine/data/T101": "turbine-101-raw",
    "wind/turbine/data/T102": "turbine-102-raw",
    "wind/turbine/data/T103": "turbine-103-raw",
}

# Configure Kafka Producer with acks='all' for RF=2 durability
kafka_conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "client.id": "mqtt-kafka-bridge",
    "acks": "all",
    "retries": 5,
    "linger.ms": 10,
}
producer = Producer(kafka_conf)


def delivery_report(err, msg):
    if err is not None:
        print(f"[Kafka Error] Failed delivery: {err}", flush=True)
    else:
        print(f"[Kafka OK] -> {msg.topic()} [P{msg.partition()}]", flush=True)


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"[MQTT] Connected to {MQTT_BROKER}:{MQTT_PORT}")
        client.subscribe("wind/turbine/data/+", qos=1)
        print("[MQTT] Subscribed to wind/turbine/data/+")
    else:
        print(f"[MQTT] Connection failed with code: {reason_code}")


def on_message(client, userdata, msg):
    print(f"[MQTT RX] {msg.topic}", flush=True)
    kafka_topic = TOPIC_MAP.get(msg.topic)
    if not kafka_topic:
        print(f"[Warning] Unmapped MQTT topic: {msg.topic}")
        return

    raw_payload = msg.payload.decode("utf-8")

    # Key by "# row" so messages distribute evenly across all 3 Kafka partitions
    try:
        data = json.loads(raw_payload)
        partition_key = str(data.get("# row", time.time_ns())).encode("utf-8")
    except json.JSONDecodeError:
        partition_key = str(time.time_ns()).encode("utf-8")

    producer.produce(
        topic=kafka_topic,
        key=partition_key,
        value=raw_payload.encode("utf-8"),
        callback=delivery_report,
    )
    producer.poll(0)

def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="kafka-bridge-worker")
    client.on_connect = on_connect
    client.on_message = on_message

    while True:
        try:
            client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
            client.loop_forever()
        except Exception as e:
            print(f"[Bridge] Reconnecting in 3s due to: {e}")
            time.sleep(3)


if __name__ == "__main__":
    main()