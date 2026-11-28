"""Enrich Kafka triggers with synthetic motion and publish a separate truth stream."""

import json
import logging
import signal
from threading import Event
from time import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from services.enrichment.config import load_settings
from services.enrichment.simulation import Simulator


LOGGER = logging.getLogger(__name__)


class PublicationError(RuntimeError):
    pass


def reject_json_constant(_value):
    raise ValueError("Invalid JSON constant")


def source_identity(message, now, max_event_age_s, max_future_s):
    try:
        payload = json.loads(message.value().decode("utf-8"), parse_constant=reject_json_constant)
        if not isinstance(payload, dict):
            raise ValueError("expected a JSON object")
        vehicle_id = payload.get("vehicleId")
        timestamp = payload.get("timestamp")
        if not isinstance(vehicle_id, str) or not vehicle_id.strip():
            raise ValueError("vehicleId must be a nonempty string")
        vehicle_id.encode("utf-8")
        if type(timestamp) is not int or timestamp <= 0:
            raise ValueError("timestamp must be a positive integer in epoch seconds")
    except (AttributeError, ValueError, RecursionError) as error:
        raise ValueError("malformed source event or missing vehicleId/timestamp") from error

    if timestamp > now + max_future_s or (max_event_age_s and timestamp < now - max_event_age_s):
        raise ValueError("timestamp is outside the configured event-age window")

    topic, partition, offset = message.topic(), message.partition(), message.offset()
    return {
        "eventId": f"{topic}:{partition}:{offset}",
        "vehicleId": vehicle_id,
        "timestamp": timestamp,
        "synthetic": True,
        "source": {"topic": topic, "partition": partition, "offset": offset},
    }


def publish_pair(producer, kafka, enriched, truth):
    deliveries = []

    def delivered(error, _message):
        deliveries.append(error)

    key = enriched["vehicleId"].encode("utf-8")
    for topic, payload in ((kafka.enriched_topic, enriched), (kafka.truth_topic, truth)):
        producer.produce(
            topic,
            key=key,
            value=json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8"),
            on_delivery=delivered,
        )
    pending = producer.flush(20)
    failures = [error.name() for error in deliveries if error is not None]
    if pending or len(deliveries) != 2 or failures:
        detail = ", ".join(failures) or "delivery acknowledgments incomplete"
        raise PublicationError(f"Could not publish both outputs for {enriched['eventId']}: {detail}")


def commit_input(consumer, message):
    offsets = consumer.commit(message=message, asynchronous=False)
    if not offsets:
        raise KafkaException(KafkaError(KafkaError._FAIL, "No offset commit result"))
    for offset in offsets:
        if offset.error is not None:
            raise KafkaException(offset.error)


def process_message(consumer, producer, kafka, simulator, message, now):
    if message.error() is not None:
        raise KafkaException(message.error())

    try:
        identity = source_identity(message, now, kafka.max_event_age_s, kafka.max_future_s)
    except ValueError as error:
        LOGGER.warning(
            "Skipping %s:%d:%d (%s)", message.topic(), message.partition(), message.offset(), error,
        )
    else:
        pair = simulator.process(identity)
        if pair is None:
            LOGGER.info("Skipping duplicate or regressing timestamp at %s", identity["eventId"])
        else:
            publish_pair(producer, kafka, *pair)

    # Intentionally discarded inputs have no outputs. Any producer error exits before this point.
    commit_input(consumer, message)


def kafka_error(error):
    if error.fatal() or error.code() == KafkaError._AUTHENTICATION:
        raise KafkaException(error)
    LOGGER.warning("Kafka connection event: %s", error.name())


def run(kafka, simulator, stop):
    connection = {**kafka.connection, "client.id": "telemetry-enrichment", "socket.timeout.ms": 10000}
    producer = Producer({
        **connection,
        "enable.idempotence": True,
        "acks": "all",
        "allow.auto.create.topics": False,
        "message.timeout.ms": 15000,
    })
    consumer = Consumer({
        **connection,
        "group.id": kafka.group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
        "auto.offset.reset": "earliest",
        "error_cb": kafka_error,
    })
    try:
        consumer.subscribe([kafka.input_topic])
        LOGGER.info("Waiting for %s as group %s", kafka.input_topic, kafka.group)
        while not stop.is_set():
            message = consumer.poll(1)
            if message is not None:
                process_message(consumer, producer, kafka, simulator, message, time())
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
        kafka, settings = load_settings()
        run(kafka, Simulator(settings), stop)
    except KafkaException as error:
        LOGGER.error("Enrichment stopped after Kafka error %s", error.args[0].name())
        return 1
    except (BufferError, PublicationError, ValueError) as error:
        LOGGER.error("Enrichment stopped: %s", error)
        return 1
    LOGGER.info("Enrichment shut down")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
