"""Consume enriched observations and publish physics localization results."""

import json
import logging
import signal
from threading import Event

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from services.physics.config import load_settings
from services.physics.localization import Localizer
from services.physics.observation import Observation


LOGGER = logging.getLogger(__name__)


class PublicationError(RuntimeError):
    pass


def publish(producer, topic, result):
    deliveries = []

    def delivered(error, _message):
        deliveries.append(error)

    producer.produce(
        topic,
        key=result["vehicleId"].encode("utf-8"),
        value=json.dumps(result, separators=(",", ":"), allow_nan=False).encode("utf-8"),
        on_delivery=delivered,
    )
    pending = producer.flush(20)
    if pending or len(deliveries) != 1 or deliveries[0] is not None:
        error = deliveries[0] if deliveries else None
        detail = error.name() if error is not None else "delivery acknowledgment incomplete"
        raise PublicationError(f"Could not publish {result['eventId']}: {detail}")


def commit_input(consumer, message):
    offsets = consumer.commit(message=message, asynchronous=False)
    if not offsets:
        raise KafkaException(KafkaError(KafkaError._FAIL, "No offset commit result"))
    for offset in offsets:
        if offset.error is not None:
            raise KafkaException(offset.error)


def process_message(consumer, producer, kafka, localizer, message):
    if message.error() is not None:
        raise KafkaException(message.error())
    try:
        event = Observation.decode(message.value(), localizer.settings.max_speed_mps)
    except ValueError as error:
        LOGGER.warning("Skipping %s:%d:%d (%s)", message.topic(), message.partition(), message.offset(), error)
    else:
        result = localizer.process(event)
        if result is not None:
            publish(producer, kafka.output_topic, result)
        else:
            LOGGER.info("Skipping duplicate or out-of-order event %s", event.event_id)

    # Intentionally discarded inputs have no output. Any publication failure exits before commit.
    commit_input(consumer, message)


def kafka_error(error):
    if error.fatal() or error.code() == KafkaError._AUTHENTICATION:
        raise KafkaException(error)
    LOGGER.warning("Kafka connection event: %s", error.name())


def run(kafka, localizer, stop):
    connection = {**kafka.connection, "client.id": "physics-localization", "socket.timeout.ms": 10000}
    producer = Producer({
        **connection, "enable.idempotence": True, "acks": "all",
        "allow.auto.create.topics": False, "message.timeout.ms": 15000,
    })
    consumer = Consumer({
        **connection, "group.id": kafka.group, "enable.auto.commit": False,
        "enable.auto.offset.store": False, "allow.auto.create.topics": False,
        "auto.offset.reset": "earliest", "error_cb": kafka_error,
    })
    try:
        consumer.subscribe([kafka.input_topic])
        LOGGER.info("Waiting for %s as group %s", kafka.input_topic, kafka.group)
        while not stop.is_set():
            message = consumer.poll(1)
            if message is not None:
                process_message(consumer, producer, kafka, localizer, message)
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
        run(kafka, Localizer(settings), stop)
    except KafkaException as error:
        LOGGER.error("Physics service stopped after Kafka error %s", error.args[0].name())
        return 1
    except (BufferError, PublicationError, ValueError) as error:
        LOGGER.error("Physics service stopped: %s", error)
        return 1
    LOGGER.info("Physics service shut down")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
