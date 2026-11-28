import json
import time
import random
import numpy as np
from datetime import datetime
import paho.mqtt.client as mqtt

# ======================
# MQTT CONFIGURATION
# ======================
BROKER = "localhost"
PORT = 1883
TURBINE_ID = "T101"
TOPIC = f"wind/turbine/data/{TURBINE_ID}"

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"producer-{TURBINE_ID}")
client.connect(BROKER, PORT, 60)
client.loop_start()  # Keeps background MQTT heartbeats and QoS 1 acks alive

# ======================
# STATISTIQUES
# ======================
WIND_MEAN = 5.982132
WIND_STD = 2.526811
WIND_MIN = 0.1
WIND_MAX = 21.56

POWER_MEAN = 504.87
POWER_STD = 519.44
POWER_MIN = -15.41
POWER_MAX = 2068.89

ENERGY_MAX = 412

NULL_PROBABILITY = 0.08   # 8% de valeurs nulles

np.random.seed(30)

# ======================
# GENERATION D'UN MESSAGE
# ======================
def maybe_null(value):
    return None if random.random() < NULL_PROBABILITY else value

def generate_message(row_id):
    # Wind speed
    wind_speed = np.random.normal(WIND_MEAN, WIND_STD)
    wind_speed = float(np.clip(wind_speed, WIND_MIN, WIND_MAX))
    wind_speed = maybe_null(round(wind_speed, 3))

    # Power
    if wind_speed is None:
        power = None
    else:
        power = wind_speed * np.random.normal(90, 25)

        if random.random() < 0.1:
            power = -abs(power)

        power = float(np.clip(power, POWER_MIN, POWER_MAX))
        power = maybe_null(round(power, 2))

    # Energy export
    if power is None or power <= 0:
        energy = 0.0
    else:
        energy = power * 0.25
        energy = float(np.clip(energy, 0, ENERGY_MAX))

    payload = {
        "turbine_id": TURBINE_ID,
        "# row": row_id,
        "data": {
            "# Date and time": datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "Wind speed (m/s)": wind_speed,
            "Energy Export (kWh)": round(energy, 2),
            "Power (kW)": power
        }
    }

    return payload

# ======================
# PUBLISH LOOP
# ======================
row = 0
try:
    while True:
        message = generate_message(row)
        client.publish(TOPIC, json.dumps(message), qos=1)
        print(json.dumps(message, indent=4))

        row += 1
        time.sleep(0.1)
except KeyboardInterrupt:
    print(f"\nStopping {TURBINE_ID} producer...")
    client.loop_stop()
    client.disconnect()