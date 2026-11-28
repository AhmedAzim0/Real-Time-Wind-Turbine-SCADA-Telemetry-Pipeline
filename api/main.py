import asyncio
import json
import os
from typing import Optional
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
import redis
import redis.asyncio as aioredis
from pymongo import MongoClient, DESCENDING

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongo-primary:27017,mongo-worker-1:27017,mongo-worker-2:27017/?replicaSet=rs0",
)

app = FastAPI(title="Wind Turbine Telemetry API", version="2.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

r_sync = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
mongo_client = MongoClient(MONGO_URI)
db = mongo_client["wind_farm"]
collection = db["telemetry"]
agg_collection = db["aggregations_1m"]

TURBINES = ["T101", "T102", "T103"]


@app.get("/health")
def health_check():
    return {"status": "ok", "redis": r_sync.ping()}


@app.get("/api/realtime/latest")
def get_all_latest():
    """Fetch the latest real-time snapshot for all 3 turbines from Redis."""
    result = {}
    for tid in TURBINES:
        raw = r_sync.get(f"turbine:{tid}:latest")
        result[tid] = json.loads(raw) if raw else None
    return result


@app.get("/api/realtime/{turbine_id}/recent")
def get_recent_window(turbine_id: str, limit: int = Query(60, ge=1, le=200)):
    """Fetch the sliding window of the most recent readings from Redis (oldest to newest)."""
    tid = turbine_id.upper()
    if tid not in TURBINES:
        raise HTTPException(status_code=404, detail="Unknown turbine ID")

    items = r_sync.lrange(f"turbine:{tid}:recent", 0, limit - 1)
    parsed = [json.loads(x) for x in reversed(items)]
    return {"turbine_id": tid, "count": len(parsed), "records": parsed}


@app.get("/api/history/{turbine_id}")
def get_mongo_history(
    turbine_id: str,
    limit: int = Query(200, ge=1, le=2000),
    status: Optional[str] = Query(None, description="Filter by NORMAL or WARNING"),
):
    """Query historical cleaned records from the MongoDB rs0 replica set."""
    tid = turbine_id.upper()
    query = {"turbine_id": tid}
    if status:
        query["status"] = status.upper()

    cursor = (
        collection.find(query, {"_id": 0, "ingested_at": 0})
        .sort("event_time", DESCENDING)
        .limit(limit)
    )
    records = list(cursor)
    records.reverse()
    return {"turbine_id": tid, "count": len(records), "records": records}


@app.get("/api/anomalies")
def get_recent_anomalies(limit: int = Query(25, ge=1, le=200)):
    """Fetch the latest records where Flink imputed power or clamped negative power."""
    cursor = (
        collection.find({"status": "WARNING"}, {"_id": 0, "ingested_at": 0})
        .sort("event_time", DESCENDING)
        .limit(limit)
    )
    records = list(cursor)
    return {"count": len(records), "anomalies": records}


@app.get("/api/summary/cumulative")
def get_cumulative_summary(
    turbine_id: str = Query("ALL"),
    start_time: Optional[str] = Query(None),
    end_time: Optional[str] = Query(None),
):
    """Compute total energy exported since the beginning of production (or within a custom period)."""
    match_stage = {}
    if turbine_id.upper() != "ALL":
        match_stage["turbine_id"] = turbine_id.upper()
    if start_time or end_time:
        match_stage["event_time"] = {}
        if start_time:
            match_stage["event_time"]["$gte"] = start_time
        if end_time:
            match_stage["event_time"]["$lte"] = end_time

    pipeline = [
        {"$match": match_stage},
        {
            "$group": {
                "_id": "$turbine_id",
                "total_energy_kwh": {"$sum": "$energy_export_kwh"},
                "avg_power_kw": {"$avg": "$power_kw"},
                "max_power_kw": {"$max": "$power_kw"},
                "avg_wind_ms": {"$avg": "$wind_speed_ms"},
                "total_samples": {"$sum": 1},
                "first_seen": {"$min": "$event_time"},
                "last_seen": {"$max": "$event_time"},
                "warning_count": {
                    "$sum": {"$cond": [{"$eq": ["$status", "WARNING"]}, 1, 0]}
                },
            }
        },
        {"$sort": {"_id": 1}},
    ]

    per_turbine = list(collection.aggregate(pipeline))
    farm_total_energy = round(sum(t["total_energy_kwh"] for t in per_turbine), 2)
    farm_total_samples = sum(t["total_samples"] for t in per_turbine)
    farm_warnings = sum(t["warning_count"] for t in per_turbine)

    return {
        "farm_total_energy_kwh": farm_total_energy,
        "farm_total_samples": farm_total_samples,
        "farm_warnings": farm_warnings,
        "per_turbine": per_turbine,
    }


@app.get("/api/aggregations/1m")
def get_windowed_aggregations(
    turbine_id: str = Query("ALL"),
    limit: int = Query(30, ge=1, le=200),
):
    """Fetch 1-minute Flink tumbling window aggregations (capacity factor, avg power, window energy)."""
    query = {} if turbine_id.upper() == "ALL" else {"turbine_id": turbine_id.upper()}
    cursor = (
        agg_collection.find(query, {"_id": 0, "ingested_at": 0})
        .sort("window_end", DESCENDING)
        .limit(limit * 3)
    )
    records = list(cursor)
    records.reverse()
    return {"records": records}


@app.get("/api/query/telemetry")
def query_flexible_telemetry(
    mode: str = Query("live", description="live | since_start | custom"),
    turbine_id: str = Query("ALL"),
    start_time: Optional[str] = Query(None),
    end_time: Optional[str] = Query(None),
    max_points: int = Query(350, ge=10, le=2000),
):
    """Unified endpoint supporting Live Redis window, Full History since start, or Custom Date/Time range."""
    tids = TURBINES if turbine_id.upper() == "ALL" else [turbine_id.upper()]
    result = {}

    if mode == "live":
        for tid in tids:
            items = r_sync.lrange(f"turbine:{tid}:recent", 0, 59)
            result[tid] = [json.loads(x) for x in reversed(items)]
        return {"mode": "live", "series": result}

    for tid in tids:
        query = {"turbine_id": tid}
        if mode == "custom" and (start_time or end_time):
            query["event_time"] = {}
            if start_time:
                query["event_time"]["$gte"] = start_time
            if end_time:
                query["event_time"]["$lte"] = end_time

        docs = list(
            collection.find(query, {"_id": 0, "ingested_at": 0}).sort("event_time", 1)
        )
        if len(docs) > max_points:
            step = max(1, len(docs) // max_points)
            docs = docs[::step]
        result[tid] = docs

    return {"mode": mode, "series": result}


@app.get("/api/stream")
async def stream_live_telemetry():
    """Server-Sent Events (SSE) endpoint backed by Redis Pub/Sub."""
    async def event_generator():
        r_async = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        pubsub = r_async.pubsub()
        await pubsub.subscribe("turbine:live")
        try:
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message and message["type"] == "message":
                    yield f"data: {message['data']}\n\n"
                await asyncio.sleep(0.05)
        finally:
            await pubsub.unsubscribe("turbine:live")
            await r_async.aclose()

    return StreamingResponse(event_generator(), media_type="text/event-stream")