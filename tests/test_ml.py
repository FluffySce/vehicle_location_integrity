import importlib
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from confluent_kafka import KafkaError, KafkaException
import fastjsonschema
import joblib
import numpy as np

from services.ml.features import EARTH_RADIUS_M, FEATURES, FeatureExtractor, Observation, gps_vector
from services.ml.main import KafkaSettings, PublicationError, load_settings, process_message, run
from services.ml.model import Inference, combine, fit_preprocessing, load_artifact, normalize, preprocess
from services.ml.train import synthetic


ROOT = Path(__file__).resolve().parents[1]
KAFKA = KafkaSettings({}, "r3ge_enriched_telemetry", "r3ge_ml_results", "r3ge_ml")


def payload(t, *, north=None, gps=True, speed=10, vehicle="vehicle-a"):
    lat = math.degrees((t * speed if north is None else north) / EARTH_RADIUS_M) if speed is not None else 0
    return {
        "eventId": f"raw:0:{t}", "vehicleId": vehicle, "timestamp": 1795860000 + t,
        "gps": {"lat": lat if gps else None, "lon": 0 if gps else None, "available": gps},
        "motion": {"speed_mps": speed, "heading_deg": 0, "acceleration_mps2": 0, "yaw_rate_radps": 0},
    }


def observe(engine, t, **kwargs):
    return engine.process(Observation.from_payload(payload(t, **kwargs)))


def values(extracted):
    return dict(zip(FEATURES, extracted.values))


class FeatureTests(unittest.TestCase):
    def test_irregular_straight_motion_and_antimeridian(self):
        extractor = FeatureExtractor()
        self.assertIsNone(observe(extractor, 0).values)
        self.assertIsNone(observe(extractor, 2).values)
        metrics = values(observe(extractor, 9))
        self.assertAlmostEqual(metrics["gps_displacement_m"], 70)
        self.assertAlmostEqual(metrics["gps_speed_mps"], 10)
        for name in ("wheel_speed_error_mps", "heading_error_rad", "acceleration_error_mps2",
                     "gps_acceleration_error_mps2", "yaw_error_radps", "rolling_residual_sigma"):
            self.assertAlmostEqual(metrics[name], 0)
        distance, bearing = gps_vector((0, 179.99), (0, -179.99))
        self.assertTrue(2200 < distance < 2250)
        self.assertAlmostEqual(bearing, math.pi / 2)

    def test_temporal_drift_shows_persistent_directional_residual(self):
        normal, drift = FeatureExtractor(), FeatureExtractor()
        for t in (0, 3, 7, 11, 15, 19):
            reference = observe(normal, t)
            shifted = observe(drift, t, north=13 * t)
        self.assertAlmostEqual(values(reference)["coherent_drift_sigma"], 0)
        self.assertGreater(values(shifted)["coherent_drift_sigma"], 2)
        self.assertGreater(values(shifted)["rolling_residual_sigma"], 4)

    def test_freeze_dropout_and_gap_reset_displacement_history(self):
        extractor = FeatureExtractor()
        observe(extractor, 0, north=0)
        observe(extractor, 2, north=0)
        self.assertGreater(values(observe(extractor, 4, north=0))["repeat_while_moving"], 30)
        dropout = observe(extractor, 6, gps=False)
        self.assertTrue(dropout.gps_unavailable)
        self.assertIn("gps_unavailable", dropout.reasons)
        self.assertIsNone(values(dropout)["rolling_residual_sigma"])
        self.assertIsNone(values(observe(extractor, 8))["gps_displacement_m"])
        gap = observe(extractor, 44)
        self.assertEqual(gap.reasons, ("sampling_gap", "warmup"))
        self.assertIsNone(observe(extractor, 49).values)
        self.assertIsNotNone(observe(extractor, 51).values)

    def test_duplicate_out_of_order_and_independent_vehicles(self):
        first, control = FeatureExtractor(), FeatureExtractor()
        observe(first, 0)
        observe(control, 0)
        observe(first, 1, vehicle="vehicle-b")
        observe(first, 3)
        observe(control, 3)
        self.assertIsNone(observe(first, 2))
        self.assertIsNone(observe(first, 3))
        duplicate_id = {**payload(4), "eventId": payload(3)["eventId"]}
        self.assertIsNone(first.process(Observation.from_payload(duplicate_id)))
        self.assertEqual(observe(first, 5), observe(control, 5))
        self.assertIsNone(observe(first, 5, vehicle="vehicle-b").values)

    def test_missing_values_and_unused_truth_are_handled(self):
        extractor = FeatureExtractor()
        observe(extractor, 0)
        observe(extractor, 1)
        original = payload(2)
        extra = {**original, "anomaly": {"type": "spoof"}, "position": {"lat": 3, "lon": 5}}
        self.assertEqual(Observation.from_payload(original), Observation.from_payload(extra))
        bad = {**original, "gps": {"lat": 91, "lon": True, "available": True}, "motion": {"speed_mps": -2}}
        result = extractor.process(Observation.from_payload(bad))
        self.assertIsNone(result.values)
        self.assertEqual(result.reasons, ("invalid_gps", "missing_motion", "insufficient_measurements"))
        with self.assertRaises(ValueError):
            Observation.decode(b'{"eventId":"x","vehicleId":"v","timestamp":false}')

    def test_synthetic_splits_are_disjoint_before_feature_extraction(self):
        datasets = {split: list(synthetic(split)) for split in ("train", "validation", "test")}
        for left, right in (("train", "validation"), ("validation", "test")):
            self.assertFalse({row.event.vehicle_id for row in datasets[left]} & {row.event.vehicle_id for row in datasets[right]})
            self.assertLess(max(row.event.timestamp for row in datasets[left]), min(row.event.timestamp for row in datasets[right]))
        self.assertEqual({row.label for row in datasets["train"]}, {"normal"})


class ModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.artifact = load_artifact()

    def test_missing_imputation_and_clipping(self):
        parameters = fit_preprocessing([[1, None], [3, None], [7, None]])
        result = preprocess([[None, None], [10**9, 1]], parameters)
        np.testing.assert_array_equal(result[0], [0.0, 0.0])
        self.assertEqual(result[1][0], 8)
        self.assertTrue(np.isfinite(result).all())

    def test_frozen_empirical_cdf_is_monotone_bounded_and_handles_ties(self):
        np.testing.assert_allclose(
            normalize([-1, 1, 2, 3, 8], np.array([1, 2, 2, 3])), [0, 0.25, 0.75, 1, 1],
        )

    def test_combined_score_retains_either_model_signal_and_explicit_dropout(self):
        result = combine(
            np.array([0.96, 0.3, 0.1]), np.array([0.1, 1.0, 0.1]), np.array([False, False, True]), 0.91,
        )
        np.testing.assert_allclose(result, [0.96, 0.91, 1])

    def test_artifact_bottleneck_and_incompatible_feature_version(self):
        autoencoder = self.artifact["autoencoder"]
        self.assertLess(min(autoencoder.hidden_layer_sizes), len(FEATURES))
        self.assertEqual(autoencoder.n_outputs_, len(FEATURES))
        with TemporaryDirectory() as directory:
            incompatible = Path(directory) / "incompatible.joblib"
            joblib.dump({**self.artifact, "feature_version": -1}, incompatible)
            with self.assertRaises(ValueError):
                load_artifact(incompatible)

    def test_repeatable_scoring_and_schema_for_warmup_normal_and_dropout(self):
        validate = fastjsonschema.compile(json.loads((ROOT / "ml-result.schema.json").read_text()))
        first, second = Inference(self.artifact), Inference(load_artifact())
        for t, gps in ((0, True), (2, True), (5, True), (8, False)):
            result = observe(first, t, gps=gps)
            self.assertEqual(result, observe(second, t, gps=gps))
            validate(result)
            self.assertEqual(result["eventId"], payload(t)["eventId"])
            if t < 5:
                self.assertFalse(result["model_ready"])
                self.assertIsNone(result["anomaly_score"])
        self.assertEqual(result["anomaly_score"], 1)
        self.assertTrue(result["is_anomaly"])
        self.assertIn("gps_unavailable", result["anomaly_reasons"])
        with self.assertRaises(fastjsonschema.JsonSchemaException):
            validate({**result, "model_ready": False})


class BrokerMessage:
    def topic(self):
        return KAFKA.source

    def partition(self):
        return 0

    def offset(self):
        return 11

    def error(self):
        return None

    def value(self):
        return json.dumps(payload(0)).encode()


class KafkaTests(unittest.TestCase):
    def fake_clients(self, timeline, fault=None):
        def produce(topic, *, key, value, on_delivery):
            if fault == "queue":
                raise BufferError
            self.assertEqual((topic, key, json.loads(value)["eventId"]), (KAFKA.destination, b"vehicle-a", "raw:0:0"))
            timeline.append("produce")
            producer.callback = on_delivery

        def flush(_):
            if fault == "missing_ack":
                return 0
            if fault == "timeout":
                return 1
            producer.callback(KafkaError(KafkaError._TRANSPORT) if fault == "delivery" else None, None)
            timeline.append("ack")
            return 0

        def commit(*, message, asynchronous):
            self.assertFalse(asynchronous)
            self.assertEqual(message.offset(), 11)
            timeline.append("commit")
            return [SimpleNamespace(error=KafkaError(KafkaError._TRANSPORT) if fault == "commit" else None)]

        producer = SimpleNamespace(produce=produce, flush=flush)
        return SimpleNamespace(commit=commit), producer

    def test_kafka_commits_warmup_result_after_delivery_and_keys_by_vehicle(self):
        timeline = []
        consumer, producer = self.fake_clients(timeline)
        process_message(consumer, producer, KAFKA, Inference(None), BrokerMessage())
        self.assertEqual(timeline, ["produce", "ack", "commit"])

    def test_delivery_failures_do_not_commit(self):
        for reason in ("delivery", "queue", "missing_ack", "timeout"):
            with self.subTest(reason=reason):
                timeline = []
                consumer, producer = self.fake_clients(timeline, reason)
                with self.assertRaises((PublicationError, BufferError)):
                    process_message(consumer, producer, KAFKA, Inference(None), BrokerMessage())
                self.assertNotIn("commit", timeline)

    def test_commit_failure_terminates_before_later_messages(self):
        timeline = []
        consumer, producer = self.fake_clients(timeline, "commit")
        module = importlib.import_module("services.ml.main")
        with patch.object(module, "Consumer") as consumer_type, patch.object(module, "Producer", return_value=producer):
            client = consumer_type.return_value
            client.poll.side_effect = [BrokerMessage(), BrokerMessage()]
            client.commit.side_effect = consumer.commit
            with self.assertRaises(KafkaException):
                run(KAFKA, Inference(None), Event())
            client.subscribe.assert_called_once_with([KAFKA.source])
            client.poll.assert_called_once()
            client.close.assert_called_once()
        self.assertEqual(timeline, ["produce", "ack", "commit"])

    @patch("services.ml.main.load_dotenv")
    def test_runtime_topic_guards_and_defaults(self, _dotenv):
        values = {"KAFKA_BOOTSTRAP_SERVERS": "example.com:9092", "KAFKA_USERNAME": "test", "KAFKA_PASSWORD": "test"}
        with patch.dict("os.environ", values, clear=True):
            settings = load_settings()
            self.assertEqual((settings.source, settings.destination, settings.group), (KAFKA.source, KAFKA.destination, KAFKA.group))
            self.assertEqual(settings.connection["security.protocol"], "SASL_PLAINTEXT")
        for value in ("r3ge_ground_truth", "r3ge_physics_results", KAFKA.destination):
            with patch.dict("os.environ", {**values, "KAFKA_ENRICHED_TOPIC": value}, clear=True), self.assertRaises(ValueError):
                load_settings()


if __name__ == "__main__":
    unittest.main()
