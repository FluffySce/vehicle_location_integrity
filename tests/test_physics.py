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

from services.enrichment.simulation import destination, distance_m
from services.physics.config import FilterSettings, KafkaSettings, load_settings
from services.physics.localization import Localizer
from services.physics.main import PublicationError, process_message, run
from services.physics.observation import Observation


ORIGIN = (12.97, 77.59)
SETTINGS = FilterSettings()
KAFKA = KafkaSettings({}, "r3ge_enriched_telemetry", "r3ge_physics_results", "r3ge_physics")
ROOT = Path(__file__).resolve().parents[1]


def event(t, *, point=None, speed=10, heading=0, acceleration=0, yaw=0, vehicle="test"):
    lat, lon = point if point is not None else (None, None)
    return {
        "eventId": f"raw:0:{t}", "vehicleId": vehicle, "timestamp": 100 + t,
        "gps": {"lat": lat, "lon": lon, "available": point is not None},
        "motion": {"speed_mps": speed, "heading_deg": heading, "acceleration_mps2": acceleration, "yaw_rate_radps": yaw},
    }


def observe(localizer, payload):
    return localizer.process(Observation.decode(json.dumps(payload).encode(), localizer.settings.max_speed_mps))


def north(meters):
    return destination(*ORIGIN, 0, meters)


def result_point(result, field="estimated_position"):
    return result[field]["lat"], result[field]["lon"]


class MotionTests(unittest.TestCase):
    def test_straight_irregular_sampling_does_not_double_count_acceleration(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN, speed=4))
        for t in (1, 4, 9):
            result = observe(engine, event(t, speed=4 + 2 * t, acceleration=2))
            self.assertAlmostEqual(distance_m(ORIGIN, result_point(result)), 4 * t + t * t, places=6)
            self.assertEqual(result["estimated_speed_mps"], 4 + 2 * t)
            self.assertEqual(result["localization_mode"], "dead-reckoning")

    def test_constant_radius_turn_and_heading_wrap(self):
        engine = Localizer(SETTINGS)
        omega = math.radians(10)
        start_heading = math.radians(350)
        observe(engine, event(0, point=ORIGIN, heading=350, yaw=omega))
        for t in range(1, 10):
            result = observe(engine, event(t, heading=(350 + 10 * t) % 360, yaw=omega))
        radius = 10 / omega
        final_heading = start_heading + math.pi / 2
        east, north_m = radius * (math.cos(start_heading) - math.cos(final_heading)), radius * (
            math.sin(final_heading) - math.sin(start_heading)
        )
        expected = destination(*ORIGIN, math.atan2(east, north_m), math.hypot(east, north_m))
        self.assertLess(distance_m(expected, result_point(result)), 0.001)
        self.assertAlmostEqual(result["estimated_heading_deg"], 80)

    def test_stationary_coordinates_do_not_trigger_freeze(self):
        engine = Localizer(SETTINGS)
        for t in range(10):
            result = observe(engine, event(t, point=ORIGIN, speed=0.2))
            self.assertEqual(result_point(result), ORIGIN)
            self.assertEqual(result["estimated_speed_mps"], 0)
            self.assertNotIn("potential_gps_freeze", result["rejection_reasons"])
        self.assertTrue(result["gps_accepted"])

    def test_state_is_independent_and_duplicate_or_old_events_do_not_mutate_it(self):
        engine, reference = Localizer(SETTINGS), Localizer(SETTINGS)
        initial = event(0, point=ORIGIN)
        observe(engine, initial)
        observe(reference, initial)
        observe(engine, event(0, point=(0, 0), heading=90, vehicle="other"))
        independent = observe(engine, event(2, vehicle="other", heading=90))
        self.assertAlmostEqual(distance_m((0, 0), result_point(independent)), 20, places=6)
        first = observe(engine, event(2, point=north(20)))
        observe(reference, event(2, point=north(20)))
        self.assertIsNone(observe(engine, event(1, point=(0, 0))))
        self.assertIsNone(observe(engine, event(2, point=(0, 0))))
        duplicate = {**event(3, point=(0, 0)), "eventId": first["eventId"]}
        self.assertIsNone(observe(engine, duplicate))
        self.assertEqual(observe(engine, event(3)), observe(reference, event(3)))

    def test_missing_wheel_falls_back_to_acceleration_and_missing_heading_uses_yaw(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        result = observe(engine, event(2, speed=None, heading=None, acceleration=2))
        self.assertAlmostEqual(distance_m(ORIGIN, result_point(result)), 24, places=6)
        self.assertEqual(result["estimated_speed_mps"], 14)
        self.assertEqual(result["estimated_heading_deg"], 0)
        self.assertCountEqual(result["motion_warnings"], ["wheel_speed_missing", "heading_missing"])
        self.assertIsNone(result["wheel_speed_disagreement_mps"])

    def test_long_gap_limits_extrapolation_and_inflates_uncertainty(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        good = observe(engine, event(1, point=north(10)))
        result = observe(engine, event(101, speed=40, heading=100))
        self.assertAlmostEqual(distance_m(result_point(good), result_point(result)), 200, places=6)
        self.assertIn("sampling_gap", result["motion_warnings"])
        self.assertGreater(result["position_uncertainty_m"], 299)

    def test_twenty_to_thirty_five_second_gaps_use_both_endpoints(self):
        for elapsed in (20, 22, 30, 35):
            with self.subTest(elapsed=elapsed):
                engine = Localizer(SETTINGS)
                observe(engine, event(0, point=ORIGIN, speed=4))
                result = observe(engine, event(elapsed, speed=12))
                self.assertAlmostEqual(distance_m(ORIGIN, result_point(result)), 8 * elapsed, places=6)
                self.assertGreater(result["position_uncertainty_m"], 10)
                self.assertEqual("sampling_gap" in result["motion_warnings"], elapsed > 20)

    def test_sparse_endpoints_allow_bounded_unobserved_motion(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN, speed=0))
        observe(engine, event(1, point=ORIGIN, speed=0))
        # A vehicle can move and stop again between two stationary endpoint samples.
        result = observe(engine, event(11, point=north(55), speed=0))
        self.assertGreater(result["gps_residual_m"], SETTINGS.max_residual_m)
        self.assertTrue(result["gps_accepted"])
        self.assertLess(distance_m(north(55), result_point(result)), 2)


class IntegrityTests(unittest.TestCase):
    def test_unavailable_first_fix_and_unverified_bootstrap(self):
        engine = Localizer(SETTINGS)
        result = observe(engine, event(0))
        self.assertEqual(result["localization_mode"], "uninitialized")
        self.assertIsNone(result["estimated_position"])
        self.assertIsNone(result["gps_residual_m"])
        result = observe(engine, event(1, point=north(10)))
        self.assertEqual(result["gps_status"], "bootstrap_unverified")
        self.assertFalse(result["gps_accepted"])
        self.assertIsNone(result["predicted_position"])
        self.assertIsNone(result["time_since_last_accepted_gps_s"])
        self.assertTrue(observe(engine, event(2, point=north(20)))["gps_accepted"])

    def test_gps_jump_is_rejected_before_update(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        observe(engine, event(1, point=north(10)))
        bad = observe(engine, event(2, point=north(510)))
        self.assertGreater(bad["gps_residual_m"], 480)
        self.assertGreater(bad["gps_implied_speed_mps"], 480)
        self.assertGreater(bad["wheel_speed_disagreement_mps"], 480)
        self.assertEqual(bad["anomaly_score"], 1)
        self.assertIn("position_residual", bad["rejection_reasons"])
        self.assertIn("gps_implied_speed", bad["rejection_reasons"])
        self.assertIn("normalized_innovation", bad["rejection_reasons"])
        self.assertEqual(bad["estimated_position"], bad["predicted_position"])
        self.assertEqual(bad["consecutive_rejected_gps"], 1)

    def test_gradual_drift_is_detected_by_the_motion_window(self):
        engine = Localizer(replace(SETTINGS, drift_limit_m=15))
        observe(engine, event(0, point=ORIGIN))
        results = [
            observe(engine, event(t, point=destination(*north(10 * t), math.pi / 2, t)))
            for t in range(1, 26)
        ]
        before, after = results[9], next(
            row for row in results if "motion_window_disagreement" in row["rejection_reasons"]
        )
        self.assertTrue(before["gps_accepted"])
        self.assertIn("motion_window_disagreement", after["rejection_reasons"])
        self.assertFalse(after["gps_accepted"])

    def test_repeated_fix_during_motion_is_flagged(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        observe(engine, event(1, point=north(10)))
        for t in range(2, 5):
            result = observe(engine, event(t, point=north(10)))
            self.assertIn("potential_gps_freeze", result["rejection_reasons"])
            self.assertEqual(result["gps_status"], "rejected")
        self.assertAlmostEqual(distance_m(ORIGIN, result_point(result)), 40, places=6)

    def test_excessive_noise_does_not_contaminate_prediction(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        observe(engine, event(1, point=north(10)))
        for t in range(2, 13):
            noisy = destination(*north(10 * t), (-1) ** t * math.pi / 2, 50)
            result = observe(engine, event(t, point=noisy))
            self.assertEqual(result["gps_status"], "rejected")
            self.assertAlmostEqual(distance_m(north(10 * t), result_point(result)), 0, places=6)

    def test_uncertainty_grows_during_dropout_and_reacquisition_needs_a_fresh_streak(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        latest = observe(engine, event(1, point=north(10)))
        for t in range(2, 18):
            after = observe(engine, event(t))
            self.assertGreater(after["position_uncertainty_m"], latest["position_uncertainty_m"])
            self.assertEqual(after["time_since_last_accepted_gps_s"], t - 1)
            self.assertEqual(after["gps_status"], "unavailable")
            self.assertEqual(after["consecutive_rejected_gps"], 0)
            latest = after
        self.assertIn("reacquisition_pending", observe(engine, event(18, point=north(180)))["rejection_reasons"])
        self.assertFalse(observe(engine, event(19, point=north(1190)))["gps_accepted"])
        for t in range(20, 28):
            self.assertIn("reacquisition_pending", observe(engine, event(t, point=north(t * 10)))["rejection_reasons"])
        accepted = observe(engine, event(28, point=north(280)))
        self.assertTrue(accepted["gps_accepted"])
        self.assertEqual(accepted["recovery_status"], "reanchored")
        self.assertEqual(accepted["position_confidence"], "provisional")
        self.assertEqual(accepted["consecutive_rejected_gps"], 0)
        self.assertEqual(accepted["position_uncertainty_m"], SETTINGS.recovery_initial_sigma_m)

    def test_invalid_measurements_are_nullable_and_extra_fields_are_ignored(self):
        engine = Localizer(SETTINGS)
        payload = event(0)
        payload["gps"] = {"available": True, "lat": 91, "lon": True}
        payload["motion"] = {"speed_mps": -1, "heading_deg": 360, "yaw_rate_radps": 3}
        output = observe(engine, payload)
        self.assertEqual(output["gps"], {"lat": None, "lon": None, "available": True})
        self.assertIn("invalid_gps_measurement", output["rejection_reasons"])
        self.assertIsNone(output["estimated_heading_deg"])
        self.assertEqual(len(output["motion_warnings"]), 4)
        base = event(0, point=ORIGIN)
        extra = {**base, "position": {"lat": 42, "lon": 16}, "anomaly": {"type": "spoof"}}
        self.assertEqual(observe(Localizer(SETTINGS), base), observe(Localizer(SETTINGS), extra))
        with self.assertRaises(ValueError):
            Observation.decode(b'{"eventId":"x","vehicleId":"v","timestamp":true}', 55)

    def test_output_schema_for_uninitialized_bootstrap_accepted_and_rejected(self):
        engine = Localizer(SETTINGS)
        validate = fastjsonschema.compile(json.loads((ROOT / "physics-result.schema.json").read_text()))
        for input_event in (event(0), event(1, point=north(10)), event(2, point=north(20)), event(3, point=(0, 0))):
            result = observe(engine, input_event)
            validate(json.loads(json.dumps(result, allow_nan=False)))
            self.assertEqual(result["eventId"], input_event["eventId"])
        with self.assertRaises(fastjsonschema.JsonSchemaValueException):
            validate({**result, "anomaly_score": 1.01})
        with self.assertRaises(fastjsonschema.JsonSchemaValueException):
            validate({**result, "gps_accepted": True})


class RecoveryTests(unittest.TestCase):
    def test_reanchors_after_bootstrap_error_over_500_meters(self):
        engine = Localizer(SETTINGS)
        seed = observe(engine, event(0, point=destination(*ORIGIN, math.pi / 2, 800)))
        self.assertEqual(seed["position_confidence"], "bootstrap_unverified")
        for t in range(1, 12):
            result = observe(engine, event(t, point=north(10 * t)))
            self.assertFalse(result["gps_accepted"])
            self.assertGreater(distance_m(north(10 * t), result_point(result)), 790)
        self.assertGreater(result["recovery_candidate_count"], 3)
        self.assertTrue(result["estimate_stale"])
        recovered = observe(engine, event(12, point=north(120)))
        self.assertEqual(recovered["recovery_status"], "reanchored")
        self.assertEqual(recovered["recovery_candidate_count"], 9)
        self.assertGreater(recovered["gps_residual_m"], 790)
        self.assertFalse(recovered["estimate_stale"])
        self.assertEqual(recovered["position_confidence"], "provisional")
        self.assertLess(distance_m(north(120), result_point(recovered)), 0.001)
        validate = fastjsonschema.compile(json.loads((ROOT / "physics-result.schema.json").read_text()))
        validate(recovered)
        with self.assertRaises(fastjsonschema.JsonSchemaValueException):
            validate({**recovered, "position_confidence": "tracking"})
        self.assertEqual(observe(engine, event(13, point=north(130)))["position_confidence"], "provisional")

    def test_stationary_recovery_uses_dwell_and_position_cluster(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=north(700), speed=0))
        for t in range(1, 21):
            gps = destination(*ORIGIN, math.pi / 2, (-1) ** t * 2)
            result = observe(engine, event(t, point=gps, speed=0.2))
            if t < 20:
                self.assertFalse(result["gps_accepted"])
            else:
                self.assertEqual(result["recovery_status"], "reanchored")
                self.assertEqual(result["recovery_candidate_count"], 17)
                self.assertLess(distance_m(ORIGIN, result_point(result)), 0.15)

    def test_reanchors_after_a_gap_leaves_a_previously_tracked_vehicle_lost(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        self.assertTrue(observe(engine, event(1, point=north(10)))["gps_accepted"])
        first = observe(engine, event(101, point=north(1010)))
        self.assertTrue(first["estimate_stale"])
        self.assertEqual(first["recovery_candidate_count"], 1)
        self.assertGreater(first["gps_residual_m"], 790)
        for t in range(102, 110):
            recovered = observe(engine, event(t, point=north(10 * t)))
        self.assertEqual(recovered["recovery_status"], "reanchored")
        self.assertLess(distance_m(north(1090), result_point(recovered)), 0.001)

    def test_sustained_offset_is_held_out_after_an_observed_jump(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        observe(engine, event(1, point=north(10)))
        for t in range(2, 92):
            offset = destination(*north(10 * t), math.pi / 2, 600)
            result = observe(engine, event(t, point=offset))
            self.assertIn("recovery_suspect_jump", result["rejection_reasons"])
            self.assertFalse(result["gps_accepted"])
            self.assertEqual(result["recovery_candidate_count"], 0)
        for t in range(92, 101):
            result = observe(engine, event(t, point=north(10 * t)))
        self.assertEqual(result["recovery_status"], "reanchored")
        self.assertLess(distance_m(north(1000), result_point(result)), 0.001)

    def test_recovers_once_motion_inconsistent_drift_ends(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        observe(engine, event(1, point=north(10)))
        results = []
        for t in range(2, 72):
            drifted = destination(*north(10 * t), math.pi / 2, 4 * (t - 1))
            results.append(observe(engine, event(t, point=drifted)))
        self.assertTrue(any("reacquisition_motion_disagreement" in r["rejection_reasons"] for r in results))
        self.assertFalse(any(r["recovery_status"] == "reanchored" for r in results))
        for t in range(72, 81):
            result = observe(engine, event(t, point=north(10 * t)))
        self.assertEqual(result["recovery_status"], "reanchored")
        self.assertGreater(result["gps_residual_m"], 0)

    def test_coherent_offset_after_blind_gap_remains_provisional(self):
        engine = Localizer(SETTINGS)
        observe(engine, event(0, point=ORIGIN))
        observe(engine, event(1, point=north(10)))
        for t in range(2, 61):
            observe(engine, event(t))
        for t in range(61, 70):
            coherent_offset = destination(*north(10 * t), math.pi / 2, 600)
            result = observe(engine, event(t, point=coherent_offset))
        self.assertEqual(result["recovery_status"], "reanchored")
        self.assertEqual(result["position_confidence"], "provisional")
        self.assertGreater(distance_m(north(690), result_point(result)), 590)

    def test_repeated_outages_for_an_hour_keep_acceptance_and_error_bounded(self):
        engine = Localizer(SETTINGS)
        recoveries, normal_accepted, normal_total = [], 0, 0
        squared_errors = []
        for t in range(3601):
            true_position = north(10 * t)
            second = t % 120
            faulty = 60 <= second < 80
            if not faulty:
                gps = true_position
            elif t // 120 % 2 == 0:
                gps = None
            else:
                gps = destination(*true_position, math.pi / 2, 600)
            result = observe(engine, event(t, point=gps))
            squared_errors.append(distance_m(true_position, result_point(result)) ** 2)
            if faulty:
                self.assertFalse(result["gps_accepted"])
            else:
                normal_total += 1
                normal_accepted += result["gps_accepted"]
            if result["recovery_status"] == "reanchored":
                recoveries.append(second - 80)
        self.assertEqual(recoveries, [8] * 30)
        self.assertGreater(normal_accepted / normal_total, 0.9)
        self.assertLess(math.sqrt(sum(squared_errors) / len(squared_errors)), 0.01)


class Message:
    def __init__(self, data=None, offset=8):
        self.data = event(0, point=ORIGIN) if data is None else data
        self.position = offset

    def error(self):
        return None

    def value(self):
        return json.dumps(self.data).encode()

    def topic(self):
        return KAFKA.input_topic

    def partition(self):
        return 0

    def offset(self):
        return self.position


class KafkaTests(unittest.TestCase):
    def fake_clients(self, timeline, *, failure=None, commit_error=None):
        consumer, producer = SimpleNamespace(), SimpleNamespace()

        def produce(topic, *, key, value, on_delivery):
            if failure == "queue":
                raise BufferError
            timeline.append(("produce", topic, key, json.loads(value)["eventId"]))
            producer.callback = on_delivery

        def flush(_timeout):
            if failure == "timeout":
                return 1
            if failure == "missing":
                return 0
            timeline.append(("delivery",))
            producer.callback(KafkaError(KafkaError._TRANSPORT) if failure == "broker" else None, None)
            return 0

        def commit(*, message, asynchronous):
            self.assertIs(asynchronous, False)
            timeline.append(("commit", message.offset()))
            return [SimpleNamespace(error=commit_error)]

        consumer.commit, producer.produce, producer.flush = commit, produce, flush
        return consumer, producer

    def test_successful_publication_precedes_commit_and_preserves_identity(self):
        timeline = []
        consumer, producer = self.fake_clients(timeline)
        process_message(consumer, producer, KAFKA, Localizer(SETTINGS), Message())
        self.assertEqual(timeline, [
            ("produce", KAFKA.output_topic, b"test", "raw:0:0"), ("delivery",), ("commit", 8),
        ])

    def test_failed_publication_never_commits(self):
        for failure in ("queue", "timeout", "missing", "broker"):
            with self.subTest(failure=failure):
                timeline = []
                consumer, producer = self.fake_clients(timeline, failure=failure)
                with self.assertRaises((PublicationError, BufferError)):
                    process_message(consumer, producer, KAFKA, Localizer(SETTINGS), Message())
                self.assertNotIn(("commit", 8), timeline)

    def test_run_stops_after_commit_failure_without_polling_a_later_message(self):
        timeline = []
        consumer, producer = self.fake_clients(timeline, commit_error=KafkaError(KafkaError._TRANSPORT))
        with patch("services.physics.main.Consumer") as consumer_type, patch(
            "services.physics.main.Producer", return_value=producer
        ):
            kafka_consumer = consumer_type.return_value
            kafka_consumer.poll.side_effect = [Message(), Message(event(1))]
            kafka_consumer.commit.side_effect = consumer.commit
            with self.assertRaises(KafkaException):
                run(KAFKA, Localizer(SETTINGS), Event())
            kafka_consumer.subscribe.assert_called_once_with([KAFKA.input_topic])
            kafka_consumer.poll.assert_called_once()
            kafka_consumer.close.assert_called_once()
        self.assertEqual([entry[0] for entry in timeline], ["produce", "delivery", "commit"])

    @patch("services.physics.config.load_dotenv")
    def test_config_defaults_and_ground_truth_topic_guard(self, _dotenv):
        env = {"KAFKA_BOOTSTRAP_SERVERS": "example.com:9092", "KAFKA_USERNAME": "test", "KAFKA_PASSWORD": "test"}
        with patch.dict("os.environ", {**env, "PHYSICS_SETTINGS": '{"gps_sigma_m":4,"reacquire_fixes":4}'}, clear=True):
            kafka, settings = load_settings()
            self.assertEqual(kafka.input_topic, KAFKA.input_topic)
            self.assertEqual(kafka.output_topic, KAFKA.output_topic)
            self.assertEqual(kafka.group, KAFKA.group)
            self.assertEqual(kafka.connection["security.protocol"], "SASL_PLAINTEXT")
            self.assertEqual(kafka.connection["sasl.mechanism"], "SCRAM-SHA-512")
            self.assertEqual(settings.gps_sigma_m, 4)
        for invalid in (
            {"KAFKA_ENRICHED_TOPIC": "r3ge_ground_truth"},
            {"KAFKA_ENRICHED_TOPIC": "truth", "KAFKA_GROUND_TRUTH_TOPIC": "truth"},
            {"KAFKA_PHYSICS_RESULTS_TOPIC": "r3ge_ground_truth"},
            {"PHYSICS_SETTINGS": '{"reacquire_fixes":1}'},
            {"PHYSICS_SETTINGS": '{"max_gap_s":1.5}'},
            {"PHYSICS_SETTINGS": '{"gps_sigma_m":false}'},
        ):
            with patch.dict("os.environ", {**env, **invalid}, clear=True), self.assertRaises(ValueError):
                load_settings()


if __name__ == "__main__":
    unittest.main()
