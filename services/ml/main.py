"""Publish ML anomaly indicators from enriched Kafka telemetry."""

from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import signal
from threading import Event

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from dotenv import load_dotenv
from threadpoolctl import threadpool_limits

from services.ml.features import Observation
from services.ml.model import Inference, load_artifact


LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class KafkaSettings:
    connection: dict
    source: str
    destination: str
    group: str


def load_settings():
    load_dotenv(Path(__file__).resolve().parents[2] / ".env")
    connection = {}
    for env_name, kafka_name in (
        ("KAFKA_BOOTSTRAP_SERVERS", "bootstrap.servers"), ("KAFKA_USERNAME", "sasl.username"),
        ("KAFKA_PASSWORD", "sasl.password"),
    ):
        value = os.environ.get(env_name)
        if not value:
            raise ValueError(f"Missing setting {env_name}")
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
    source = os.environ.get("KAFKA_ENRICHED_TOPIC") or "r3ge_enriched_telemetry"
    destination = os.environ.get("KAFKA_ML_RESULTS_TOPIC") or "r3ge_ml_results"
    reserved = {
        "r3ge_ground_truth", "r3ge_physics_results", os.environ.get("KAFKA_GROUND_TRUTH_TOPIC"),
        os.environ.get("KAFKA_PHYSICS_RESULTS_TOPIC"),
    }
    if source == destination or {source, destination} & reserved:
        raise ValueError("Use distinct ML input and output topics outside physics and ground truth")
    return KafkaSettings(connection, source, destination, os.environ.get("KAFKA_ML_GROUP") or "r3ge_ml")


class PublicationError(RuntimeError):
    pass


def publish(producer, topic, result):
    deliveries = []

    def delivered(error, _message):
        deliveries.append(error)

    producer.produce(
        topic, key=result["vehicleId"].encode("utf-8"),
        value=json.dumps(result, separators=(",", ":"), allow_nan=False).encode("utf-8"),
        on_delivery=delivered,
    )
    pending = producer.flush(20)
    if pending or len(deliveries) != 1 or deliveries[0] is not None:
        detail = deliveries[0].name() if deliveries and deliveries[0] is not None else "delivery acknowledgment incomplete"
        raise PublicationError(f"Could not publish {result['eventId']}: {detail}")


def process_message(consumer, producer, settings, inference, message):
    if message.error() is not None:
        raise KafkaException(message.error())
    try:
        observation = Observation.decode(message.value())
    except ValueError as error:
        LOGGER.warning("Skipping %s:%d:%d (%s)", message.topic(), message.partition(), message.offset(), error)
    else:
        result = inference.process(observation)
        if result is not None:
            publish(producer, settings.destination, result)
        else:
            LOGGER.info("Skipping duplicate or out-of-order event %s", observation.event_id)

    # Intentionally discarded inputs have no output. A producer error exits before commit.
    committed = consumer.commit(message=message, asynchronous=False)
    if not committed:
        raise KafkaException(KafkaError(KafkaError._FAIL, "No offset commit result"))
    for partition in committed:
        if partition.error is not None:
            raise KafkaException(partition.error)


def kafka_error(error):
    if error.fatal() or error.code() == KafkaError._AUTHENTICATION:
        raise KafkaException(error)
    LOGGER.warning("Kafka connection event: %s", error.name())


def run(settings, inference, stop):
    shared = {**settings.connection, "client.id": "ml-anomaly-detection", "socket.timeout.ms": 10000}
    producer = Producer({
        **shared, "enable.idempotence": True, "acks": "all",
        "allow.auto.create.topics": False, "message.timeout.ms": 15000,
    })
    consumer = Consumer({
        **shared, "group.id": settings.group, "enable.auto.commit": False, "enable.auto.offset.store": False,
        "allow.auto.create.topics": False, "auto.offset.reset": "earliest", "error_cb": kafka_error,
    })
    try:
        consumer.subscribe([settings.source])
        LOGGER.info("Waiting for %s as group %s", settings.source, settings.group)
        while not stop.is_set():
            message = consumer.poll(1)
            if message is not None:
                process_message(consumer, producer, settings, inference, message)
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
        settings = load_settings()
        inference = Inference(load_artifact())
        with threadpool_limits(limits=1):
            run(settings, inference, stop)
    except KafkaException as error:
        LOGGER.error("ML service stopped after Kafka error %s", error.args[0].name())
        return 1
    except (OSError, ValueError, BufferError, PublicationError) as error:
        LOGGER.error("ML service stopped: %s", error)
        return 1
    LOGGER.info("ML service shut down")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
