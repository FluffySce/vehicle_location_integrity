"""Publish immutable JSON payloads to stdout or Kafka."""

import json
import logging
from time import monotonic


TOPIC = "simulator-output"
LOG = logging.getLogger(__name__)


def encode(event: dict) -> str:
    return json.dumps(event, separators=(",", ":"), allow_nan=False)


class StdoutPublisher:
    def publish(self, event: dict) -> None:
        print(encode(event), flush=True)

    def poll(self) -> None:
        pass

    def close(self) -> None:
        pass


class KafkaPublisher:
    def __init__(self, producer, delivery_timeout_s: float) -> None:
        self.producer = producer
        self.delivery_timeout_s = delivery_timeout_s
        self.failed_deliveries = 0

    def publish(self, event: dict) -> None:
        meta = event["meta"]
        key = meta["vehicle_id"].encode("utf-8")
        payload = encode(event).encode("utf-8")
        identity = (
            meta["simulation_run_id"], meta["vehicle_id"], meta["sequence_id"], event["stream"]
        )

        def delivered(error, _message) -> None:
            if error is not None:
                self.failed_deliveries += 1
                LOG.error("Kafka delivery failed for %s/%s/%s/%s (%s)", *identity, error)

        deadline = monotonic() + 2.0
        while True:
            try:
                self.producer.produce(TOPIC, key=key, value=payload, on_delivery=delivered)
                return
            except BufferError as exc:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise RuntimeError(f"Kafka queue remained full for {identity!r}") from exc
                self.producer.poll(min(0.1, remaining))
                self._check_deliveries()

    def _check_deliveries(self) -> None:
        if self.failed_deliveries:
            raise RuntimeError(f"{self.failed_deliveries} Kafka deliveries failed")

    def poll(self) -> None:
        self.producer.poll(0)
        self._check_deliveries()

    def close(self) -> None:
        pending = self.producer.flush(self.delivery_timeout_s + 1)
        if pending:
            raise RuntimeError(f"Kafka shutdown timed out with {pending} messages still pending")
        self._check_deliveries()
