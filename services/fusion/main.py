"""Kafka runner for the read/acknowledge/commit evidence join."""

from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import signal
from threading import Event
from time import monotonic

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from dotenv import load_dotenv

from services.fusion.join import Joiner, OffsetLedger, decode
from services.fusion.policy import Fusion


LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class Settings:
    connection: dict
    physics_topic: str = "r3ge_physics_results"
    ml_topic: str = "r3ge_ml_results"
    output_topic: str = "r3ge_fusion_results"
    group: str = "r3ge_fusion"
    timeout_s: float = 2
    max_pending: int = 1024
    max_inflight: int = 4096


def option(name, default, convert, lower, upper):
    try:
        value = convert(os.environ.get(name) or default)
        if lower <= value <= upper:
            return value
    except ValueError:
        pass
    raise ValueError(f"{name} must be between {lower} and {upper}")


def load_settings():
    load_dotenv(Path(__file__).resolve().parents[2] / ".env")
    connection = {}
    for name, kafka_name in (
        ("KAFKA_BOOTSTRAP_SERVERS", "bootstrap.servers"), ("KAFKA_USERNAME", "sasl.username"),
        ("KAFKA_PASSWORD", "sasl.password"),
    ):
        if not (value := os.environ.get(name)):
            raise ValueError(f"Missing setting {name}")
        connection[kafka_name] = value
    protocol = (os.environ.get("KAFKA_SECURITY_PROTOCOL") or "SASL_PLAINTEXT").upper()
    if protocol not in {"SASL_PLAINTEXT", "SASL_SSL"}:
        raise ValueError("KAFKA_SECURITY_PROTOCOL must be SASL_PLAINTEXT or SASL_SSL")
    connection.update({
        "security.protocol": protocol,
        "sasl.mechanism": os.environ.get("KAFKA_SASL_MECHANISM") or "SCRAM-SHA-512",
    })
    if protocol == "SASL_SSL" and (ca := os.environ.get("KAFKA_SSL_CA_LOCATION")):
        connection["ssl.ca.location"] = ca
    topics = (
        os.environ.get("KAFKA_PHYSICS_RESULTS_TOPIC") or "r3ge_physics_results",
        os.environ.get("KAFKA_ML_RESULTS_TOPIC") or "r3ge_ml_results",
        os.environ.get("KAFKA_FUSION_RESULTS_TOPIC") or "r3ge_fusion_results",
    )
    forbidden = {
        "r3ge_ground_truth", "r3ge_enriched_telemetry", "r3ge_vehicle_telematics",
        *(os.environ.get(name) for name in ("KAFKA_GROUND_TRUTH_TOPIC", "KAFKA_ENRICHED_TOPIC", "KAFKA_RAW_TOPIC")),
    }
    if len(set(topics)) != 3 or set(topics) & forbidden:
        raise ValueError("Fusion topics must be distinct derived-result topics")
    pending = option("FUSION_MAX_PENDING", 1024, int, 1, 10000)
    return Settings(
        connection, *topics, group=os.environ.get("KAFKA_FUSION_GROUP") or "r3ge_fusion",
        timeout_s=option("FUSION_JOIN_TIMEOUT_S", 2, float, 0.05, 60),
        max_pending=pending, max_inflight=option("FUSION_MAX_INFLIGHT", max(4096, 2 * pending), int, pending, 40000),
    )


def publish(producer, topic, result):
    deliveries = []

    def delivered(error, _message):
        deliveries.append(error)

    producer.produce(
        topic, key=result["vehicleId"].encode("utf-8"),
        value=json.dumps(result, separators=(",", ":"), allow_nan=False).encode("utf-8"),
        on_delivery=delivered,
    )
    if producer.flush(20) or len(deliveries) != 1 or deliveries[0] is not None:
        raise RuntimeError(f"Fusion output was not acknowledged for {result['eventId']}")


class Processor:
    def __init__(self, consumer, producer, settings):
        self.consumer, self.producer, self.settings = consumer, producer, settings
        self.sources = {settings.physics_topic: "physics", settings.ml_topic: "ml"}
        self.joiner = Joiner(settings.timeout_s, settings.max_pending)
        self.ledger = OffsetLedger()
        self.fusion = Fusion()

    def finalize(self, record):
        result = self.fusion.process(record)
        publish(self.producer, self.settings.output_topic, result)
        self.joiner.acknowledged(result["eventId"], record)

    def commit_ready(self):
        offsets = self.ledger.ready_offsets()
        if not offsets:
            return
        response = self.consumer.commit(
            offsets=[TopicPartition(topic, partition, offset) for (topic, partition), offset in offsets.items()],
            asynchronous=False,
        )
        returned = {}
        for part in response or ():
            if part.error is not None:
                raise KafkaException(part.error)
            returned[part.topic, part.partition] = part.offset
        if returned != offsets:
            raise RuntimeError("Kafka returned an incomplete fusion offset commit")
        self.ledger.committed(offsets)

    def tick(self, now):
        for joined in self.joiner.expire(now):
            self.finalize(joined)
        self.commit_ready()
        while self.ledger.size >= self.settings.max_inflight:
            if not self.joiner.pending:
                raise RuntimeError("Fusion receipt budget exhausted without pending work")
            self.finalize(self.joiner.evict(now))
            self.commit_ready()

    def receive(self, message, now):
        if message.error() is not None:
            raise KafkaException(message.error())
        self.tick(now)
        topic, partition, offset = message.topic(), message.partition(), message.offset()
        receipt = self.ledger.record(topic, partition, offset)
        try:
            payload = decode(message.value())
        except ValueError as error:
            LOGGER.warning("Discarding %s:%d:%d (%s)", topic, partition, offset, error)
            receipt.done = True
        else:
            for record in self.joiner.add(self.sources[topic], payload, receipt, now):
                self.finalize(record)
        self.commit_ready()


def kafka_error(error):
    if error.fatal() or error.code() == KafkaError._AUTHENTICATION:
        raise KafkaException(error)
    LOGGER.warning("Kafka connection event: %s", error.name())


def run(settings, stop):
    shared = {**settings.connection, "client.id": "evidence-fusion", "socket.timeout.ms": 10000}
    producer = Producer({
        **shared, "enable.idempotence": True, "acks": "all", "allow.auto.create.topics": False,
        "message.timeout.ms": 15000,
    })
    consumer = Consumer({
        **shared, "group.id": settings.group, "enable.auto.commit": False, "enable.auto.offset.store": False,
        "allow.auto.create.topics": False, "auto.offset.reset": "earliest", "error_cb": kafka_error,
    })
    revoked = False

    def revoke(_consumer, _partitions):
        nonlocal revoked
        revoked = True

    try:
        processor = Processor(consumer, producer, settings)
        consumer.subscribe([settings.physics_topic, settings.ml_topic], on_revoke=revoke, on_lost=revoke)
        LOGGER.info("Waiting for physics and ML as group %s", settings.group)
        while not stop.is_set():
            message = consumer.poll(min(0.1, settings.timeout_s))
            if revoked:
                # Pending offsets are still uncommitted. Rebuild the join after reassignment.
                raise RuntimeError("Fusion partition ownership changed; restart to replay pending work")
            if message is None:
                processor.tick(monotonic())
            else:
                processor.receive(message, monotonic())
    finally:
        consumer.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()

    def shutdown(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    try:
        run(load_settings(), stop)
    except KafkaException as error:
        LOGGER.error("Fusion stopped after Kafka error %s", error.args[0].name())
        return 1
    except (RuntimeError, OSError, ValueError, BufferError) as error:
        LOGGER.error("Fusion stopped: %s", error)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
