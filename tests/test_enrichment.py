from copy import deepcopy
from dataclasses import replace
import json
import math
from pathlib import Path
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from confluent_kafka import KafkaError, KafkaException
import fastjsonschema

from services.enrichment.config import AnomalySettings, KafkaSettings, SensorNoise, SimulationSettings, load_settings
from services.enrichment.main import PublicationError, process_message, run, source_identity
from services.enrichment.simulation import Simulator, distance_m


TOPIC = "r3ge_vehicle_telematics"
KAFKA = KafkaSettings({}, TOPIC, "r3ge_enriched_telemetry", "r3ge_ground_truth", "r3ge_enrichment", 0, 300)
QUIET = SensorNoise(gps_m=0, speed_mps=0, heading_deg=0, acceleration_mps2=0, yaw_rate_radps=0)
BASE = SimulationSettings(starts=((12.9716, 77.5946),), anomalies={})
ROOT = Path(__file__).resolve().parents[1]


class Message:
    def __init__(self, timestamp=100, offset=42, vehicle="v1", payload=None):
        self.position = offset
        self.payload = payload if payload is not None else json.dumps({
            "vehicleId": vehicle, "timestamp": timestamp,
            "location": {"lat": -89, "lon": -155}, "speed": 500, "rpm": -1, "ignition": "unreliable",
        }).encode()

    def value(self):
        return self.payload

    def topic(self):
        return TOPIC

    def partition(self):
        return 1

    def offset(self):
        return self.position

    def error(self):
        return None


def generate(simulator, timestamp, offset=42, vehicle="v1"):
    return simulator.process(source_identity(Message(timestamp, offset, vehicle), timestamp, 0, 300))


def coordinates(payload):
    return payload["lat"], payload["lon"]


def drive_straight(simulator, vehicle_id="v1"):
    vehicle = simulator.vehicles[vehicle_id]
    vehicle.target_speed_mps = 14
    vehicle.target_yaw_radps = 0
    vehicle.command_remaining_s = 60


class SimulationTests(unittest.TestCase):
    def test_displacement_is_integrated_from_speed(self):
        simulator = Simulator(replace(BASE, noise=QUIET, starts=((0, 179.99999),)))
        _, first = generate(simulator, 100)
        drive_straight(simulator)
        simulator.vehicles["v1"].heading_rad = math.pi / 2
        _, second = generate(simulator, 102, 43)
        self.assertAlmostEqual(second["speed_mps"], 5)
        self.assertAlmostEqual(distance_m(coordinates(first["position"]), coordinates(second["position"])), 5, places=6)
        self.assertLess(second["position"]["lon"], 0)
        self.assertAlmostEqual(second["heading_deg"], 90)

    def test_acceleration_braking_stationarity_and_turns_have_bounds(self):
        simulator = Simulator(BASE)
        _, previous = generate(simulator, 100)
        readings = []
        for second in range(101, 601):
            _, current = generate(simulator, second, second)
            readings.append(current)
            self.assertLessEqual(0, current["speed_mps"])
            self.assertLessEqual(current["speed_mps"], BASE.max_speed_mps)
            self.assertGreaterEqual(current["acceleration_mps2"], -BASE.max_braking_mps2)
            self.assertLessEqual(current["acceleration_mps2"], BASE.max_acceleration_mps2)
            self.assertLessEqual(abs(current["yaw_rate_radps"]), BASE.max_yaw_rate_radps)
            peak_speed = max(current["speed_mps"], previous["speed_mps"])
            self.assertLessEqual(abs(current["yaw_rate_radps"]) * peak_speed, BASE.max_lateral_acceleration_mps2 + 1e-12)
            self.assertAlmostEqual(
                distance_m(coordinates(previous["position"]), coordinates(current["position"])),
                (previous["speed_mps"] + current["speed_mps"]) / 2,
                places=6,
            )
            previous = current
        self.assertTrue(any(row["acceleration_mps2"] > 0 for row in readings))
        self.assertTrue(any(row["acceleration_mps2"] < 0 for row in readings))
        self.assertTrue(any(row["yaw_rate_radps"] for row in readings))
        self.assertTrue(any(row["speed_mps"] == 0 for row in readings))

    def test_large_gap_parks_without_teleporting(self):
        simulator = Simulator(replace(BASE, max_gap_s=3))
        generate(simulator, 100)
        drive_straight(simulator)
        _, before = generate(simulator, 104, 43)
        drive_straight(simulator)
        _, after = generate(simulator, 1_000_000, 44)
        self.assertEqual(after["timestamp"], 1_000_000)
        self.assertEqual(after["speed_mps"], 0)
        self.assertEqual(after["acceleration_mps2"], 0)
        self.assertLess(distance_m(coordinates(before["position"]), coordinates(after["position"])), 100)

    def test_reproducibility_and_independent_vehicles(self):
        settings = replace(BASE, anomalies={"spoof": AnomalySettings(0.7, 6, 120)})
        single, interleaved = Simulator(settings), Simulator(settings)
        for second in range(100, 160):
            other = generate(interleaved, second, second + 200, "other")
            expected = generate(single, second, second)
            actual = generate(interleaved, second, second)
            self.assertEqual(actual, expected)
            self.assertNotEqual(actual[1]["heading_deg"], other[1]["heading_deg"])
        self.assertNotEqual(generate(Simulator(settings), 100), generate(Simulator(replace(settings, seed=43)), 100))

    def test_timestamp_duplicates_and_regression_do_not_change_state(self):
        simulator, control = Simulator(BASE), Simulator(BASE)
        self.assertEqual(generate(simulator, 100), generate(control, 100))
        self.assertIsNone(generate(simulator, 100, 43))
        self.assertIsNone(generate(simulator, 99, 44))
        self.assertEqual(generate(simulator, 105, 45), generate(control, 105, 45))

    def test_motion_sensor_noises_are_independent_and_configurable(self):
        quiet, noisy = Simulator(replace(BASE, noise=QUIET)), Simulator(BASE)
        generate(quiet, 100)
        generate(noisy, 100)
        drive_straight(quiet)
        drive_straight(noisy)
        quiet_data, quiet_truth = generate(quiet, 105)
        noisy_data, noisy_truth = generate(noisy, 105)
        self.assertEqual(quiet_truth, noisy_truth)
        self.assertEqual(quiet_data["gps"]["lat"], quiet_truth["position"]["lat"])
        self.assertNotEqual(noisy_data["gps"]["lat"], noisy_truth["position"]["lat"])
        for field, value in quiet_data["motion"].items():
            self.assertEqual(value, quiet_truth[field])
            self.assertNotEqual(value, noisy_data["motion"][field])

    def test_all_anomalies_and_normal_periods_preserve_truth_and_motion(self):
        scenarios = {
            "spoof": 100,
            "drift": 80,
            "dropout": None,
            "freeze": None,
            "excessive_noise": 35,
        }
        for kind, severity in scenarios.items():
            with self.subTest(kind=kind):
                settings = replace(BASE, noise=QUIET, anomaly_cooldown_s=3)
                control = Simulator(settings)
                treated = Simulator(replace(settings, anomalies={kind: AnomalySettings(1, 4, severity)}))
                outputs = {}
                for second in range(100, 111):
                    ordinary, reference = generate(control, second, second)
                    observed, truth = generate(treated, second, second)
                    outputs[second] = observed, truth
                    self.assertEqual(reference, {**truth, "anomaly": reference["anomaly"]})
                    self.assertEqual(ordinary["motion"], observed["motion"])
                    self.assertNotIn("anomaly", observed)
                    self.assertNotIn("position", observed)
                    if second == 100:
                        drive_straight(control)
                        drive_straight(treated)
                for second in (100, 105, 106, 107):
                    self.assertEqual(outputs[second][1]["anomaly"]["type"], "normal")
                for second in (101, 102, 103, 104, 108):
                    self.assertEqual(outputs[second][1]["anomaly"]["type"], kind)
                    self.assertTrue(outputs[second][1]["anomaly"]["active"])
                for second in (101, 102, 104):
                    observed, truth = outputs[second]
                    gps, reference = observed["gps"], coordinates(truth["position"])
                    if kind == "dropout":
                        self.assertEqual(gps, {"available": False, "lat": None, "lon": None})
                        self.assertIsNone(truth["anomaly"]["severity_m"])
                    elif kind == "freeze":
                        self.assertEqual(gps, outputs[100][0]["gps"])
                        self.assertGreater(truth["anomaly"]["severity_m"], 0)
                    elif kind == "spoof":
                        self.assertAlmostEqual(distance_m(coordinates(gps), reference), severity, places=6)
                    elif kind == "drift":
                        self.assertAlmostEqual(distance_m(coordinates(gps), reference), (second - 101) * severity / 4, places=6)
                    else:
                        self.assertGreater(distance_m(coordinates(gps), reference), 0)
                        self.assertEqual(truth["anomaly"]["severity_m"], severity)


class ContractTests(unittest.TestCase):
    def test_source_identity_validates_used_fields_and_event_age(self):
        valid = source_identity(Message(), 105, 10, 3)
        self.assertEqual(valid["eventId"], f"{TOPIC}:1:42")
        self.assertEqual(valid["vehicleId"], "v1")
        self.assertEqual(valid["source"], {"topic": TOPIC, "partition": 1, "offset": 42})
        for message in (
            Message(payload=b"null"),
            Message(payload=b"\xff"),
            Message(payload=b'{"vehicleId":"v1","timestamp":true}'),
            Message(payload=b'{"vehicleId":"v1","timestamp":NaN}'),
            Message(payload=br'{"vehicleId":"\ud800","timestamp":100}'),
            Message(timestamp=94),
            Message(timestamp=109),
        ):
            with self.subTest(payload=message.payload), self.assertRaises(ValueError):
                source_identity(message, 105, 10, 3)

    def test_published_contracts_validate_normal_and_all_fault_types(self):
        validate_enriched = fastjsonschema.compile(json.loads((ROOT / "enriched-telemetry.schema.json").read_text()))
        validate_truth = fastjsonschema.compile(json.loads((ROOT / "ground-truth.schema.json").read_text()))
        specs = {
            "dropout": AnomalySettings(1, 5),
            "freeze": AnomalySettings(1, 5),
            "spoof": AnomalySettings(1, 5, 100),
            "drift": AnomalySettings(1, 5, 50),
            "excessive_noise": AnomalySettings(1, 5, 20),
        }
        for kind, spec in specs.items():
            simulator = Simulator(replace(BASE, anomalies={kind: spec}))
            for timestamp in (100, 101, 102, 106):
                enriched, truth = generate(simulator, timestamp, timestamp)
                validate_enriched(enriched)
                validate_truth(truth)
                self.assertEqual(enriched["eventId"], truth["eventId"])
                self.assertEqual(enriched["source"], truth["source"])
                self.assertTrue(enriched["synthetic"] and truth["synthetic"])
        with self.assertRaises(fastjsonschema.JsonSchemaValueException):
            validate_enriched({**enriched, "position": truth["position"]})
        with self.assertRaises(fastjsonschema.JsonSchemaValueException):
            validate_enriched({**enriched, "anomaly": truth["anomaly"]})
        with self.assertRaises(fastjsonschema.JsonSchemaValueException):
            validate_enriched({**enriched, "gps": {"available": False, "lat": 0, "lon": None}})
        with self.assertRaises(fastjsonschema.JsonSchemaValueException):
            validate_truth({**truth, "anomaly": {"type": "normal", "active": True, "severity_m": 0}})

    @patch("services.enrichment.config.load_dotenv")
    def test_environment_defaults_and_validated_overrides(self, _dotenv):
        env = {"KAFKA_BOOTSTRAP_SERVERS": "kafka.example.com:9092", "KAFKA_USERNAME": "test", "KAFKA_PASSWORD": "test"}
        with patch.dict("os.environ", env, clear=True):
            kafka, simulation = load_settings()
            self.assertEqual(kafka.connection["security.protocol"], "SASL_PLAINTEXT")
            self.assertEqual(kafka.connection["sasl.mechanism"], "SCRAM-SHA-512")
            self.assertEqual(kafka.group, KAFKA.group)
            self.assertEqual(simulation.anomalies, SimulationSettings().anomalies)
        with patch.dict("os.environ", {
            **env, "ENRICHMENT_START_POSITIONS": "[[0,179]]", "ENRICHMENT_ANOMALIES": "{}",
            "ENRICHMENT_SENSOR_NOISE": '{"gps_m":0.5}', "ENRICHMENT_MAX_EVENT_AGE_S": "120",
        }, clear=True):
            kafka, simulation = load_settings()
            self.assertEqual(simulation.starts, ((0, 179),))
            self.assertEqual(simulation.anomalies, {})
            self.assertEqual(simulation.noise.gps_m, 0.5)
            self.assertEqual(kafka.max_event_age_s, 120)
        for override in (
            {"KAFKA_ENRICHED_TOPIC": TOPIC},
            {"ENRICHMENT_START_POSITIONS": "[[91,0]]"},
            {"ENRICHMENT_SENSOR_NOISE": '{"gps_m":NaN}'},
            {"ENRICHMENT_ANOMALIES": '{"dropout":{"probability":1,"duration_s":1},"freeze":{"probability":0.1,"duration_s":2}}'},
        ):
            with patch.dict("os.environ", {**env, **override}, clear=True), self.assertRaises(ValueError):
                load_settings()


class FakeProducer:
    def __init__(self, timeline, failure=None):
        self.timeline = timeline
        self.failure = failure
        self.initial = 0
        self.outbox = []

    def produce(self, topic, *, key, value, on_delivery):
        if self.failure == "queue" and len(self.outbox) == 1:
            raise BufferError("test queue full")
        self.outbox.append((topic, key, json.loads(value), on_delivery))

    def flush(self, _timeout):
        pending = self.outbox[self.initial:]
        self.initial = len(self.outbox)
        for index, (topic, _key, payload, callback) in enumerate(pending):
            if self.failure == "timeout" and index == 1:
                return 1
            if self.failure == "missing_callback" and index == 1:
                return 0
            error = KafkaError(KafkaError._TRANSPORT) if self.failure == index else None
            callback(error, None)
            self.timeline.append(("delivery", topic, payload["eventId"]))
        return 0


class FakeConsumer:
    def __init__(self, timeline, commit_error=None):
        self.timeline = timeline
        self.commit_error = commit_error

    def commit(self, *, message, asynchronous):
        assert asynchronous is False
        self.timeline.append(("commit", message.offset()))
        return [SimpleNamespace(error=self.commit_error)]


class KafkaTests(unittest.TestCase):
    def test_both_deliveries_use_vehicle_key_and_precede_offset_commit(self):
        timeline = []
        consumer, producer = FakeConsumer(timeline), FakeProducer(timeline)
        process_message(consumer, producer, KAFKA, Simulator(BASE), Message(), 100)
        event = f"{TOPIC}:1:42"
        self.assertEqual(timeline, [
            ("delivery", KAFKA.enriched_topic, event), ("delivery", KAFKA.truth_topic, event), ("commit", 42),
        ])
        self.assertEqual([record[1] for record in producer.outbox], [b"v1", b"v1"])

    def test_delivery_failures_and_missing_acks_prevent_commit(self):
        for failure in (0, 1, "timeout", "missing_callback", "queue"):
            with self.subTest(failure=failure):
                timeline = []
                consumer, producer = FakeConsumer(timeline), FakeProducer(timeline, failure)
                with self.assertRaises((PublicationError, BufferError)):
                    process_message(consumer, producer, KAFKA, Simulator(BASE), Message(), 100)
                self.assertFalse(any(item[0] == "commit" for item in timeline))
                retry = FakeProducer([])
                process_message(FakeConsumer([]), retry, KAFKA, Simulator(BASE), Message(), 100)
                self.assertEqual(producer.outbox[0][2]["eventId"], retry.outbox[0][2]["eventId"])

    def test_run_stops_before_next_offset_on_one_sided_publication_failure(self):
        with patch("services.enrichment.main.Consumer") as consumer_type, patch(
            "services.enrichment.main.Producer", return_value=FakeProducer([], 1)
        ):
            consumer = consumer_type.return_value
            consumer.poll.side_effect = [Message(), Message(timestamp=101, offset=43)]
            with self.assertRaises(PublicationError):
                run(KAFKA, Simulator(BASE), Event())
            consumer.poll.assert_called_once()
            consumer.commit.assert_not_called()
            consumer.close.assert_called_once()

    def test_commit_failure_is_raised_after_delivery(self):
        timeline = []
        consumer = FakeConsumer(timeline, KafkaError(KafkaError._TRANSPORT))
        with self.assertRaises(KafkaException):
            process_message(consumer, FakeProducer(timeline), KAFKA, Simulator(BASE), Message(), 100)
        self.assertEqual([entry[0] for entry in timeline], ["delivery", "delivery", "commit"])

    def test_discarded_triggers_are_consumed_without_outputs(self):
        timeline = []
        consumer, producer = FakeConsumer(timeline), FakeProducer(timeline)
        simulator = Simulator(BASE)
        generate(simulator, 100)
        specs = (
            Message(100, 43), Message(99, 44), Message(payload=b"invalid", offset=45),
            Message(80, 46), Message(500, 47),
        )
        for message in specs:
            process_message(consumer, producer, replace(KAFKA, max_event_age_s=10), simulator, message, 100)
        self.assertEqual(timeline, [("commit", offset) for offset in range(43, 48)])
        self.assertEqual(producer.outbox, [])


if __name__ == "__main__":
    unittest.main()
