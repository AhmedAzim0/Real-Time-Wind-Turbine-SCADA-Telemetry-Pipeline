import json
from datetime import datetime, timezone
from pyflink.common import SimpleStringSchema, Time, WatermarkStrategy
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TumblingProcessingTimeWindows

KAFKA_BOOTSTRAP = "kafka-1:29092,kafka-2:29092,kafka-3:29092"
RATED_MAX_POWER_KW = 2068.89  # Matches POWER_MAX in your generator

TURBINE_PIPELINES = [
    ("T101", "turbine-101-raw", "turbine-101-clean"),
    ("T102", "turbine-102-raw", "turbine-102-clean"),
    ("T103", "turbine-103-raw", "turbine-103-clean"),
]


def clean_telemetry(raw_json: str):
    try:
        payload = json.loads(raw_json)
        data = payload.get("data", {})

        turbine_id = payload.get("turbine_id", "UNKNOWN")
        row_id = payload.get("# row")
        event_time = data.get("# Date and time")
        wind_speed = data.get("Wind speed (m/s)")
        power = data.get("Power (kW)")

        if wind_speed is None or event_time is None:
            return None

        wind_speed = float(wind_speed)
        flags = []

        if power is None:
            power = round(wind_speed * 90.0, 2)
            flags.append("POWER_IMPUTED")
        else:
            power = float(power)

        if power < 0.0:
            power = 0.0
            flags.append("NEGATIVE_POWER_CLAMPED")

        energy = 0.0 if power <= 0.0 else round(min(power * 0.25, 412.0), 2)
        status = "WARNING" if flags else "NORMAL"

        cleaned_record = {
            "turbine_id": turbine_id,
            "row_id": row_id,
            "event_time": event_time,
            "wind_speed_ms": round(wind_speed, 3),
            "power_kw": round(power, 2),
            "energy_export_kwh": energy,
            "status": status,
            "cleaning_flags": flags,
        }
        return json.dumps(cleaned_record)
    except Exception:
        return None


class TurbineWindowAggregator(ProcessWindowFunction):
    def process(self, key, context, elements):
        records = [json.loads(e) for e in elements]
        if not records:
            return

        count = len(records)
        avg_power = sum(r["power_kw"] for r in records) / count
        max_power = max(r["power_kw"] for r in records)
        avg_wind = sum(r["wind_speed_ms"] for r in records) / count
        total_energy = sum(r["energy_export_kwh"] for r in records)
        warnings = sum(1 for r in records if r["status"] == "WARNING")
        capacity_factor = (avg_power / RATED_MAX_POWER_KW) * 100.0

        window_end_iso = datetime.fromtimestamp(
            context.window().end / 1000.0, tz=timezone.utc
        ).strftime("%Y-%m-%d %H:%M:%S")

        agg_payload = {
            "turbine_id": key,
            "window_end": window_end_iso,
            "sample_count": count,
            "avg_power_kw": round(avg_power, 2),
            "max_power_kw": round(max_power, 2),
            "avg_wind_speed_ms": round(avg_wind, 3),
            "window_energy_kwh": round(total_energy, 2),
            "capacity_factor_pct": round(capacity_factor, 2),
            "warning_count": warnings,
        }
        yield json.dumps(agg_payload)


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(3)
    env.enable_checkpointing(10000)

    clean_streams = []

    for turbine_id, raw_topic, clean_topic in TURBINE_PIPELINES:
        source = (
            KafkaSource.builder()
            .set_bootstrap_servers(KAFKA_BOOTSTRAP)
            .set_topics(raw_topic)
            .set_group_id(f"flink-cleaner-{turbine_id.lower()}")
            .set_starting_offsets(KafkaOffsetsInitializer.latest())
            .set_value_only_deserializer(SimpleStringSchema())
            .build()
        )

        sink = (
            KafkaSink.builder()
            .set_bootstrap_servers(KAFKA_BOOTSTRAP)
            .set_record_serializer(
                KafkaRecordSerializationSchema.builder()
                .set_topic(clean_topic)
                .set_value_serialization_schema(SimpleStringSchema())
                .build()
            )
            .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build()
        )

        cleaned_stream = (
            env.from_source(source, WatermarkStrategy.no_watermarks(), f"Source-{raw_topic}")
            .map(clean_telemetry, output_type=Types.STRING())
            .filter(lambda r: r is not None)
        )

        cleaned_stream.sink_to(sink).name(f"Sink-{clean_topic}")
        clean_streams.append(cleaned_stream)

    # Union all 3 clean streams and compute 1-minute tumbling window aggregations
    unified_clean = clean_streams[0].union(*clean_streams[1:])

    agg_stream = (
        unified_clean.key_by(lambda r: json.loads(r)["turbine_id"], key_type=Types.STRING())
        .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
        .process(TurbineWindowAggregator(), output_type=Types.STRING())
    )

    agg_sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic("turbine-1min-agg")
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

    agg_stream.sink_to(agg_sink).name("Sink-turbine-1min-agg")
    env.execute("Wind-Turbine-Cleaner-And-Window-Aggregator")


if __name__ == "__main__":
    main()