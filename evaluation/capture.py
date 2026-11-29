"""Capture recent Kafka records without joining production groups or writing offsets."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
import uuid

from confluent_kafka import Consumer, KafkaException, TopicPartition
from dotenv import dotenv_values

TOPICS = {
    "raw": "r3ge_vehicle_telematics",
    "enriched": "r3ge_enriched_telemetry",
    "truth": "r3ge_ground_truth",
    "physics": "r3ge_physics_results",
    "ml": "r3ge_ml_results",
    "fusion": "r3ge_fusion_results",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--minutes", type=int, default=30)
    parser.add_argument("--partition-limit", type=int, default=6000)
    args = parser.parse_args()
    settings = dotenv_values(Path(__file__).resolve().parents[1] / ".env")
    os.umask(0o077)
    args.output.mkdir()
    started = datetime.now(timezone.utc)
    consumer = Consumer({
        "bootstrap.servers": settings["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": settings.get("KAFKA_SECURITY_PROTOCOL") or "SASL_PLAINTEXT",
        "sasl.mechanism": settings.get("KAFKA_SASL_MECHANISM") or "SCRAM-SHA-512",
        "sasl.username": settings["KAFKA_USERNAME"], "sasl.password": settings["KAFKA_PASSWORD"],
        "group.id": "r3ge_debug_phase8_" + uuid.uuid4().hex[:12],
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "allow.auto.create.topics": False, "auto.offset.reset": "error",
    })
    manifest = {"started_at": started.isoformat(), "window_minutes": args.minutes, "topics": {}}
    try:
        metadata = consumer.list_topics(timeout=15)
        partitions, ends = [], {}
        for alias, topic in TOPICS.items():
            found = metadata.topics.get(topic)
            if not found or found.error:
                manifest["topics"][alias] = {"topic": topic, "unavailable": True}
                continue
            item = manifest["topics"][alias] = {"topic": topic, "records": 0, "invalid_json": 0, "partitions": {}}
            for index in sorted(found.partitions):
                part = TopicPartition(topic, index)
                low, high = consumer.get_watermark_offsets(part, timeout=10)
                item["partitions"][str(index)] = {"low": low, "high": high}
                if low < high:
                    partitions.append(TopicPartition(topic, index, int(started.timestamp() * 1000) - args.minutes * 60000))
                    ends[topic, index] = (low, high)
        assignments, remaining = [], {}
        for offset in consumer.offsets_for_times(partitions, timeout=15) if partitions else []:
            if offset.error:
                raise KafkaException(offset.error)
            key = offset.topic, offset.partition
            low, high = ends[key]
            begin = min(high, max(low, high - args.partition_limit, offset.offset if offset.offset >= 0 else high))
            alias = next(alias for alias, topic in TOPICS.items() if topic == offset.topic)
            manifest["topics"][alias]["partitions"][str(offset.partition)]["start"] = begin
            if begin < high:
                assignments.append(TopicPartition(offset.topic, offset.partition, begin))
                remaining[key] = high
        consumer.assign(assignments)
        from contextlib import ExitStack
        with ExitStack() as stack:
            outputs = {topic: stack.enter_context((args.output / f"{alias}.jsonl").open("w"))
                       for alias, topic in TOPICS.items()}
            by_topic = {item["topic"]: item for item in manifest["topics"].values()}
            deadline = time.monotonic() + 90
            while remaining and time.monotonic() < deadline:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                key = message.topic(), message.partition()
                high = remaining.get(key)
                if high is None:
                    continue
                item = by_topic[key[0]]
                if message.offset() < high:
                    try:
                        payload = json.loads(message.value())
                        if not isinstance(payload, dict):
                            raise ValueError("Expected object")
                    except (TypeError, ValueError):
                        item["invalid_json"] += 1
                    else:
                        stamp_type, stamp = message.timestamp()
                        outputs[key[0]].write(json.dumps({"payload": payload, "partition": key[1],
                            "offset": message.offset(), "broker_time_ms": stamp, "timestamp_type": stamp_type},
                            separators=(",", ":")) + "\n")
                        item["records"] += 1
                if message.offset() + 1 >= high:
                    consumer.pause([TopicPartition(*key)])
                    del remaining[key]
            manifest["unfinished_partitions"] = [list(key) for key in remaining]
    finally:
        consumer.close()
        manifest["finished_at"] = datetime.now(timezone.utc).isoformat()
        (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        for alias, detail in manifest["topics"].items():
            print(alias, detail.get("records", "unavailable"))


if __name__ == "__main__":
    main()
