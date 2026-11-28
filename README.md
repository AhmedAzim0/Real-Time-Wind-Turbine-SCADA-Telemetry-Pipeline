### How to Run the Project



##### **1. Start the Project**



```bash
docker compose up -d --build
```



##### **2. Verify That the Topics Were Created Successfully**



```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka-1:29092
```



##### **3. Start the Flink Cleaner Job**



```bash
docker exec -d flink-jobmanager /opt/flink/bin/flink run -d -py /opt/flink/usrlib/turbine\_cleaner.py
```



##### **4. Start the Python Turbine Producers**





Now that Mosquitto, Kafka, the bridge, and Flink are all up and listening, open 3 separate terminal windows (or tabs) and launch your generators:

**Terminal 1:**

```bash
python Turibne\_101\_Data\_Generator.py
```

**Terminal 2:**

```bash
python Turibne\_102\_Data\_Generator.py
```

**Terminal 3:**

```bash
python Turibne\_103\_Data\_Generator.py\\
```

## 

##### **5. Verify Cleaned Data Flowing in Kafka**





```bash
docker exec -it kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:29092 --topic turbine-101-clean
```





##### **6. Verify Redis Is Receiving Live Snapshots \& Rolling Lists**



```bash
docker exec redis redis-cli GET turbine:T101:latest
docker exec redis redis-cli LLEN turbine:T101:recent
```

**Verification:** GET returns the latest cleaned JSON string for T101, and LLEN returns a count up to 100.



##### **7. Verify MongoDB rs0 Is Archiving Documents**



```bash
docker exec mongo-primary mongosh --quiet --eval "db.getSiblingDB('wind\_farm').telemetry.countDocuments()"
```

**Verification:** Returns a growing integer document count (> 0), and running `db.getSiblingDB('wind\_farm').telemetry.findOne()` displays a cleaned turbine document with ingested\_at.



##### **8. Verify the FastAPI Swagger UI and Live Endpoints**



Open http://localhost:8000/docs or test http://localhost:8000/api/realtime/latest in your browser.

**Verification:** Returns a JSON object with live telemetry payloads for T101, T102, and T103.



##### **9. Open the Real-Time Dash SCADA Dashboard**



Navigate to http://localhost:8050 in your browser while your Python generators, bridge, Flink job, and consumers are running.

**Verification:**

* You see green ● LIVE STREAMING.
* Live KPI metrics updating every second.
* Three colored line series (T101, T102, T103) scrolling across both charts.
* The MongoDB audit table listing POWER\_IMPUTED and NEGATIVE\_POWER\_CLAMPED events cleaned by PyFlink.

