import json
import logging
import os
from pathlib import Path
import signal
import sqlite3
from contextlib import closing
from threading import Event

from confluent_kafka import Consumer, KafkaError, KafkaException
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATABASE_PATH = PROJECT_ROOT / "data" / "telemetry.db"
DEFAULT_TOPIC = "r3ge_vehicle_telematics"
LOGGER = logging.getLogger(__name__)

CREATE_TELEMETRY = """
CREATE TABLE IF NOT EXISTS telemetry (
    topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset INTEGER NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (topic, kafka_partition, kafka_offset)
)
"""


def required_setting(name):
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"Missing Kafka setting {name}")
    return value


def load_kafka_config():
    load_dotenv(PROJECT_ROOT / ".env")
    protocol = os.environ.get("KAFKA_SECURITY_PROTOCOL") or "SASL_SSL"
    config = {
        "bootstrap.servers": required_setting("KAFKA_BOOTSTRAP_SERVERS"),
        "group.id": required_setting("KAFKA_COLLECTOR_GROUP"),
        "security.protocol": protocol,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
        "socket.timeout.ms": 10000,
    }
    if protocol.upper().startswith("SASL_"):
        config.update({
            "sasl.mechanism": os.environ.get("KAFKA_SASL_MECHANISM") or "SCRAM-SHA-512",
            "sasl.username": required_setting("KAFKA_USERNAME"),
            "sasl.password": required_setting("KAFKA_PASSWORD"),
        })
    if ca_location := os.environ.get("KAFKA_SSL_CA_LOCATION"):
        config["ssl.ca.location"] = ca_location
    return config, os.environ.get("KAFKA_RAW_TOPIC") or DEFAULT_TOPIC


def report_kafka_error(error):
    if error.fatal() or error.code() == KafkaError._AUTHENTICATION:
        raise KafkaException(error)
    LOGGER.warning("Kafka connection event: %s", error)


def reject_json_constant(value):
    raise ValueError(f"Invalid JSON constant {value}")


def persist_message(database, message):
    position = (message.topic(), message.partition(), message.offset())
    try:
        value = message.value()
        if value is None:
            raise ValueError("missing payload")
        payload = value.decode("utf-8")
        if not isinstance(json.loads(payload, parse_constant=reject_json_constant), dict):
            raise ValueError("expected a JSON object")
    except (ValueError, RecursionError) as error:
        raise ValueError(f"Invalid telemetry at {position}: {error}") from error

    with database:
        result = database.execute(
            """
            INSERT INTO telemetry (topic, kafka_partition, kafka_offset, payload)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING
            """,
            (*position, payload),
        )
    return result.rowcount == 1


def run_collector(config, topic, database_path, stop):
    database_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(database_path, timeout=10)) as database:
        database.execute(CREATE_TELEMETRY)
        consumer = Consumer({**config, "error_cb": report_kafka_error})
        try:
            consumer.subscribe([topic])
            LOGGER.info("Listening for %s and writing to %s", topic, database_path)
            while not stop.is_set():
                message = consumer.poll(timeout=1)
                if message is None:
                    continue
                if message.error() is not None:
                    raise KafkaException(message.error())

                inserted = persist_message(database, message)
                # Stop on a failed insert or commit so a later offset cannot skip this record.
                for partition in consumer.commit(message=message, asynchronous=False):
                    if partition.error is not None:
                        raise KafkaException(partition.error)
                LOGGER.info(
                    "%s %s partition %d offset %d",
                    "Stored" if inserted else "Already stored",
                    message.topic(),
                    message.partition(),
                    message.offset(),
                )
        finally:
            consumer.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()

    def request_shutdown(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)
    try:
        config, topic = load_kafka_config()
        run_collector(config, topic, DATABASE_PATH, stop)
    except (KafkaException, OSError, sqlite3.Error, ValueError) as error:
        LOGGER.error("Collector stopped: %s", error)
        return 1
    LOGGER.info("Collector shut down")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
