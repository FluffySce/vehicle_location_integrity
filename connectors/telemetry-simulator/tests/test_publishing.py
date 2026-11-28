import json
import unittest

from publishing import KafkaPublisher, TOPIC


EVENT = {
    "schema_version": "1.0",
    "stream": "telemetry",
    "meta": {
        "vehicle_id": "vehicle-001",
        "simulation_run_id": "c8b86133-acae-41cc-a3dd-c93f8a3f86fe",
        "sequence_id": 1,
        "timestamp": "2026-01-01T00:00:01.000Z",
    },
    "gps": {},
    "can": {},
}


class TestProducer:
    def __init__(self, *, queue_full=False, delivery_error=None):
        self.queue_full = queue_full
        self.delivery_error = delivery_error
        self.attempts = []
        self.callback = None

    def produce(self, topic, *, key, value, on_delivery):
        self.attempts.append((topic, key, value))
        if self.queue_full:
            self.queue_full = False
            raise BufferError("queue full")
        self.callback = on_delivery

    def poll(self, _timeout):
        if self.callback is not None:
            callback, self.callback = self.callback, None
            callback(self.delivery_error, None)

    def flush(self, timeout):
        self.poll(timeout)
        return 0


class PublishingTests(unittest.TestCase):
    def test_queue_retry_uses_the_same_topic_key_and_payload(self):
        producer = TestProducer(queue_full=True)
        publisher = KafkaPublisher(producer, delivery_timeout_s=10)
        publisher.publish(EVENT)
        publisher.close()
        self.assertEqual(len(producer.attempts), 2)
        self.assertEqual(*producer.attempts)
        topic, key, payload = producer.attempts[0]
        self.assertEqual(topic, TOPIC)
        self.assertEqual(key, b"vehicle-001")
        self.assertEqual(json.loads(payload), EVENT)

    def test_terminal_delivery_error_during_shutdown_is_reported(self):
        producer = TestProducer(delivery_error="broker timed out")
        publisher = KafkaPublisher(producer, delivery_timeout_s=10)
        publisher.publish(EVENT)
        with self.assertLogs("publishing", level="ERROR") as logged:
            with self.assertRaisesRegex(RuntimeError, "1 Kafka deliveries failed"):
                publisher.close()
        self.assertIn(EVENT["meta"]["simulation_run_id"], logged.output[0])
        self.assertIn("vehicle-001/1/telemetry", logged.output[0])
