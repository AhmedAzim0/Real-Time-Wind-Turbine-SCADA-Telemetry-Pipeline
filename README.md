# Project Overview: Real-Time Wind Turbine SCADA \& Telemetry Pipeline

This project is an end-to-end, local distributed streaming and analytics platform for monitoring three wind turbines (T101, T102, and T103) from raw simulated sensor generation all the way to an interactive SCADA dashboard.

## 1. End-to-End Architecture

Plaintext

Python Producers (T101, T102, T103)

&#x20;      │  MQTT (port 1883)

&#x20;      ▼

Mosquitto Broker

&#x20;      │

&#x20;      ▼

MQTT-to-Kafka Bridge (mqtt-kafka-bridge)

&#x20;      │

&#x20;      ├──► Raw Kafka Topics (turbine-101/102/103-raw, 3 partitions, RF=2)

&#x20;      │           │

&#x20;      │           ▼

&#x20;      │     PyFlink Job (turbine\_cleaner.py)

&#x20;      │     ├── Cleans null/negative power \& imputes missing values

&#x20;      │     ├── Emits to Clean Topics (turbine-101/102/103-clean)

&#x20;      │     └── Computes 1-min tumbling windows -> turbine-1min-agg

&#x20;      │                 │

&#x20;      │                 ├──────────────────────────┐

&#x20;      │                 ▼                          ▼

&#x20;      │         Redis (Real-Time)         MongoDB Replica Set (rs0)

&#x20;      │         ├── Latest snapshots        ├── wind\_farm.telemetry

&#x20;      │         ├── Recent rolling lists  └── wind\_farm.aggregations\_1m

&#x20;      │         └── Pub/Sub (turbine:live)

&#x20;      │                 │                          │

&#x20;      │                 └────────────┬─────────────┘

&#x20;      │                              ▼

&#x20;      │                  FastAPI Backend (port 8000)

&#x20;      │                              │

&#x20;      │                              ▼

&#x20;      └──────────────────► Dash UI (port 8050)

## 2. Core Components \& Responsibilities

Data Generators (Turibne\_101/102/103\_Data\_Generator.py): Python scripts publishing JSON wind turbine telemetry (wind\_speed\_ms, power\_kw, timestamps, and row IDs) over MQTT (wind/turbine/data/T101, T102, T103).

Message Broker \& Bridge (mosquitto + mqtt-kafka-bridge): Mosquitto receives MQTT telemetry on port 1883, and the Python bridge relays messages into Kafka's 3-broker KRaft cluster (kafka-1, kafka-2, kafka-3).

Stream Processing \& Windowing (flink\_jobs/turbine\_cleaner.py): A PyFlink job running on JobManager and TaskManager that:

Normalizes payloads, imputes missing power values, clamps negative power readings to 0.0, and attaches cleaning flags (POWER\_IMPUTED, NEGATIVE\_POWER\_CLAMPED) into turbine-101/102/103-clean.

Unions the cleaned streams and computes 1-minute tumbling window aggregations (avg\_power\_kw, max\_power\_kw, avg\_wind\_speed\_ms, window\_energy\_kwh, capacity\_factor\_pct, and warning\_count) published to turbine-1min-agg.

Dual Storage Layer (redis + MongoDB rs0):

Redis Consumer (consumers/redis\_consumer.py): Stores per-turbine latest state, rolling recent lists, and 1-minute window summaries while broadcasting live updates over Redis Pub/Sub (turbine:live).

MongoDB Consumer (consumers/mongo\_consumer.py): Batches cleaned records and 1-minute aggregations with w="majority" into a 3-node rs0 replica set (wind\_farm.telemetry and wind\_farm.aggregations\_1m).

Serving \& Visualization (api/main.py + dashboard/app.py):

FastAPI exposes live Redis endpoints, Server-Sent Events (GET /api/stream), MongoDB historical queries, cumulative energy export summaries (GET /api/summary/cumulative), and 1-minute window data (GET /api/aggregations/1m).

Dash provides KPI cards (including cumulative energy exported since start and 1-minute capacity factor), time-series charts, turbine and time-range controls (live, since\_start, custom), auto-refresh toggle, and a Flink cleaning audit table.

## 3. Current Status

Operational: MQTT ingestion, the MQTT-to-Kafka bridge, raw and clean Kafka topics, PyFlink cleaning, Redis and MongoDB rs0 consumers, FastAPI endpoints, and the Dash dashboard (including cumulative energy tracking and time-horizon controls).

Remaining Polish: Verifying that turbine-1min-agg windows are flowing into wind\_farm.aggregations\_1m so the 1-Min Tumbling Window: Capacity Factor (%) chart populates continuously.

## How to Run the Project
### check first !!
#### check your ports and networks , because this may cause some errors during the exectution of the project , for example :
```bash
Get-Process -Id 6232
Stop-Process -Id 6232 -Force
```
### **1. Start the Project**
```bash
docker compose up -d 

```

### **2. Verify That the Topics Were Created Successfully**

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka-1:29092
```

### **3. Start the Flink Cleaner Job**

```bash
docker exec -d flink-jobmanager /opt/flink/bin/flink run -d -py /opt/flink/usrlib/turbine\\\_cleaner.py
```

### **4. Start the Python Turbine Producers**

Now that Mosquitto, Kafka, the bridge, and Flink are all up and listening, open 3 separate terminal windows (or tabs) and launch your generators:

**Terminal 1:**

```bash
python Turibne\\\_101\\\_Data\\\_Generator.py
```

**Terminal 2:**

```bash
python Turibne\\\_102\\\_Data\\\_Generator.py
```

**Terminal 3:**

```bash
python Turibne\\\_103\\\_Data\\\_Generator.py\\\\
```

### **5. Verify Cleaned Data Flowing in Kafka**

```bash
docker exec -it kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:29092 --topic turbine-101-clean
```

### **6. Verify Redis Is Receiving Live Snapshots \& Rolling Lists**

```bash
docker exec redis redis-cli GET turbine:T101:latest
docker exec redis redis-cli LLEN turbine:T101:recent
```

**Verification:** GET returns the latest cleaned JSON string for T101, and LLEN returns a count up to 100.

### **7. Verify MongoDB rs0 Is Archiving Documents**

```bash
docker exec mongo-primary mongosh --quiet --eval "db.getSiblingDB('wind\\\_farm').telemetry.countDocuments()"
```

**Verification:** Returns a growing integer document count (> 0), and running `db.getSiblingDB('wind\\\_farm').telemetry.findOne()` displays a cleaned turbine document with ingested\_at.

### **8. Verify the FastAPI Swagger UI and Live Endpoints**

Open http://localhost:8000/docs or test http://localhost:8000/api/realtime/latest in your browser.

**Verification:** Returns a JSON object with live telemetry payloads for T101, T102, and T103.

### **9. Open the Real-Time Dash SCADA Dashboard**

Navigate to http://localhost:8050 in your browser while your Python generators, bridge, Flink job, and consumers are running.

**Verification:**

* You see green ● LIVE STREAMING.
* Live KPI metrics updating every second.
* Three colored line series (T101, T102, T103) scrolling across both charts.
* The MongoDB audit table listing POWER\_IMPUTED and NEGATIVE\_POWER\_CLAMPED events cleaned by PyFlink.
