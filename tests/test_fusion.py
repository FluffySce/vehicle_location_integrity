import json
from pathlib import Path
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from confluent_kafka import KafkaError, KafkaException
import fastjsonschema

from services.fusion.join import Joined, Joiner, OffsetLedger, Receipt
from services.fusion.main import Processor, Settings, load_settings, run
from services.fusion.policy import Fusion


ROOT = Path(__file__).resolve().parents[1]
SETTINGS = Settings({})
GPS = {"lat": 12.94, "lon": 77.61}
PREDICTION = {"lat": 12.9401, "lon": 77.61}


def physics(event="id", vehicle="vehicle-a", timestamp=100, **extra):
    return {
        "eventId": event, "vehicleId": vehicle, "timestamp": timestamp,
        "gps": {**GPS, "available": True}, "anomaly_score": 0.1, "gps_accepted": True,
        "gps_status": "accepted", "localization_mode": "GPS-assisted", "recovery_status": "tracking",
        "estimate_stale": False, "position_confidence": "tracking", "position_uncertainty_m": 4,
        "estimated_position": GPS, "predicted_position": PREDICTION, "time_since_last_accepted_gps_s": 0,
        "rejection_reasons": [], "motion_warnings": [], **extra,
    }


def ml(event="id", vehicle="vehicle-a", timestamp=100, **extra):
    return {
        "eventId": event, "vehicleId": vehicle, "timestamp": timestamp,
        "model_ready": True, "is_anomaly": False,
        "anomaly_score": 0.3, "isolation_forest_score": 0.3, "autoencoder_score": 0.3, "anomaly_reasons": [],
        **extra,
    }


def assessed(fusion, p=None, m=None):
    return fusion.process(Joined(p, m, [], "matched" if p and m else "timeout", 12, False))


def reasons(result):
    return {reason["code"] for reason in result["reasons"]}


class JoinTests(unittest.TestCase):
    def test_match_in_both_arrival_orders_and_deduplicate(self):
        for first, second in ((("physics", physics()), ("ml", ml())), (("ml", ml()), ("physics", physics()))):
            with self.subTest(first=first[0]):
                join = Joiner(2, 4)
                a, b, c = Receipt(0), Receipt(1), Receipt(2)
                self.assertEqual(list(join.add(*first, a, 10)), [])
                self.assertEqual(list(join.add(*first, b, 10.1)), [])
                pending, = join.add(*second, c, 10.2)
                self.assertEqual(pending.status, "matched")
                self.assertAlmostEqual(pending.wait_ms, 200)
                self.assertFalse(any(r.done for r in (a, b, c)))
                join.acknowledged("id", pending)
                self.assertTrue(all(r.done for r in (a, b, c)))
                duplicate = Receipt(3)
                self.assertEqual(list(join.add(*second, duplicate, 11)), [])
                self.assertTrue(duplicate.done)

    def test_timeout_missing_each_side_and_capacity_bound(self):
        join = Joiner(2, 1)
        p, m = Receipt(0), Receipt(1)
        list(join.add("physics", physics("a", timestamp=99999999), p, 10))
        self.assertEqual(list(join.expire(11.99)), [])
        expired, = join.add("ml", ml("b", timestamp=1), m, 11.99)
        self.assertEqual(expired.status, "capacity")
        self.assertEqual(assessed(Fusion(), expired.physics)["fusion_mode"], "physics_only")
        self.assertEqual(len(join.pending), 1)
        self.assertFalse(m.done)
        timeout, = join.expire(14)
        self.assertEqual(timeout.status, "timeout")
        self.assertEqual(assessed(Fusion(), None, timeout.ml)["fusion_mode"], "ml_only")
        join.acknowledged("b", timeout)
        late = Receipt(2)
        self.assertEqual(list(join.add("physics", physics("b", timestamp=1), late, 20)), [])
        self.assertTrue(late.done)

    def test_timestamp_or_vehicle_mismatch_never_combines_evidence(self):
        for counterpart in (ml(timestamp=101), ml(vehicle="another")):
            join = Joiner(2, 4)
            self.assertEqual(list(join.add("physics", physics(), Receipt(0), 10)), [])
            result, = join.add("ml", counterpart, Receipt(1), 10.5)
            self.assertEqual(result.status, "identity_mismatch")
            self.assertIsNone(result.ml)
            self.assertEqual(result.physics["vehicleId"], "vehicle-a")

    def test_conflicting_same_source_duplicate_keeps_first_result(self):
        join = Joiner(2, 4)
        list(join.add("physics", physics(), Receipt(0), 10))
        list(join.add("physics", physics(anomaly_score=1), Receipt(1), 10))
        result, = join.add("ml", ml(), Receipt(2), 10.5)
        self.assertTrue(result.duplicate_conflict)
        self.assertEqual(result.physics["anomaly_score"], 0.1)

    def test_offset_gaps_and_pending_prefix(self):
        ledger = OffsetLedger()
        first = ledger.record("topic", 0, 8)
        ledger.record("topic", 0, 14).done = True
        ledger.record("other", 1, 22).done = True
        self.assertEqual(ledger.ready_offsets(), {("other", 1): 23})
        ledger.committed(ledger.ready_offsets())
        first.done = True
        self.assertEqual(ledger.ready_offsets(), {("topic", 0): 15})
        ledger.committed(ledger.ready_offsets())
        self.assertEqual(ledger.size, 0)


class PolicyTests(unittest.TestCase):
    def test_normal_gps_selects_physics_and_raw_fallback_has_no_uncertainty(self):
        accepted = assessed(Fusion(), physics(), ml())
        self.assertEqual(accepted["integrity_status"], "trusted")
        self.assertEqual(accepted["selected_position"], GPS)
        self.assertEqual(accepted["position_source"], "physics_estimate")
        self.assertEqual(accepted["position_uncertainty_m"], 4)
        self.assertEqual(accepted["localization_confidence"], "high")
        fallback = assessed(Fusion(), physics(estimated_position={"lat": 200, "lon": 77}), ml())
        self.assertEqual(fallback["position_source"], "raw_gps")
        self.assertIsNone(fallback["position_uncertainty_m"])

    def test_spoof_and_freeze_act_immediately_even_without_ml(self):
        for reason in ("gps_implied_speed", "potential_gps_freeze", "recovery_suspect_jump"):
            output = assessed(Fusion(), physics(gps_status="rejected", gps_accepted=False, rejection_reasons=[reason]))
            self.assertEqual(output["integrity_status"], "untrusted")
            self.assertTrue(output["is_anomaly"])
            self.assertIsNone(output["selected_position"])
            self.assertIn("physics_contradiction", reasons(output))

    def test_drift_alert_on_accepted_fix_uses_prior_and_prevents_contaminated_followup(self):
        fusion = Fusion()
        assessed(fusion, physics("initial"), ml("initial"))
        drift = assessed(fusion, physics("drift", timestamp=102), ml(
            "drift", timestamp=102, is_anomaly=True, anomaly_score=0.94,
            isolation_forest_score=0.94, anomaly_reasons=["persistent_directional_disagreement"],
        ))
        self.assertTrue(drift["is_anomaly"])
        self.assertEqual(drift["position_source"], "motion_prediction")
        self.assertIsNone(drift["position_uncertainty_m"])
        self.assertIn("anchor_risk", reasons(drift))
        for stamp in (103, 104, 105):
            clean = assessed(fusion, physics(str(stamp), timestamp=stamp), ml(str(stamp), timestamp=stamp))
            self.assertEqual(clean["position_source"], "unavailable" if stamp < 105 else "physics_estimate")
        self.assertEqual(clean["integrity_status"], "suspicious")
        self.assertFalse(clean["is_anomaly"])
        self.assertIn("recent_alert", reasons(clean))

    def test_dropout_uses_only_supported_prediction_and_overrides_scores(self):
        fusion = Fusion()
        assessed(fusion, physics("initial"), ml("initial"))
        drop = assessed(fusion, physics("drop", timestamp=102, gps={"available": False, "lat": None, "lon": None},
            gps_status="unavailable", gps_accepted=False, localization_mode="dead-reckoning",
            estimated_position=PREDICTION, time_since_last_accepted_gps_s=2), ml(
                "drop", timestamp=102, anomaly_reasons=["gps_unavailable"],
        ))
        self.assertEqual(drop["integrity_status"], "unavailable")
        self.assertEqual(drop["gps_trust_score"], 0)
        self.assertEqual(drop["fused_anomaly_score"], 1)
        self.assertEqual(drop["position_source"], "motion_prediction")
        self.assertEqual(drop["position_uncertainty_m"], 4)

    def test_quiet_recovery_warmup_stale_position_and_high_uncertainty(self):
        result = assessed(Fusion(), physics(
            gps_accepted=False, gps_status="rejected", anomaly_score=0.5, estimate_stale=True,
            recovery_status="collecting", position_confidence="stale", rejection_reasons=["reacquisition_pending"],
        ), ml(model_ready=False, anomaly_score=None))
        self.assertFalse(result["is_anomaly"])
        self.assertEqual(result["integrity_status"], "unknown")
        self.assertEqual(result["position_source"], "unavailable")
        self.assertCountEqual(reasons(result), {"estimate_stale", "ml_warmup", "recovery_pending", "no_reliable_position"})
        reanchored = assessed(Fusion(), physics(recovery_status="reanchored", position_confidence="provisional"), ml())
        self.assertEqual(reanchored["localization_confidence"], "low")
        oversized = assessed(Fusion(), physics(position_uncertainty_m=400), ml())
        self.assertIsNone(oversized["selected_position"])

    def test_invalid_coordinates_and_ml_only_unknown(self):
        invalid = assessed(Fusion(), physics(gps={"lat": 91, "lon": True, "available": True}), ml())
        self.assertEqual(invalid["integrity_status"], "untrusted")
        self.assertIsNone(invalid["selected_position"])
        self.assertFalse(invalid["gps_position"]["available"])
        ml_only = assessed(Fusion(), None, ml())
        self.assertEqual(ml_only["integrity_status"], "unknown")
        self.assertIsNone(ml_only["gps_trust_score"])
        self.assertIsNone(ml_only["gps_position"])

    def test_temporal_state_isolated_and_older_output_cannot_overwrite(self):
        fusion = Fusion()
        assessed(fusion, physics("recent", timestamp=102), ml("recent", timestamp=102))
        old = assessed(fusion, physics("older", timestamp=101), ml("older", timestamp=101, is_anomaly=True))
        self.assertIn("out_of_order", reasons(old))
        self.assertEqual(fusion.vehicles["vehicle-a"].timestamp, 102)
        self.assertFalse(fusion.vehicles["vehicle-a"].tainted)
        other = assessed(fusion, physics(vehicle="other"), ml(vehicle="other"))
        self.assertEqual(other["integrity_status"], "trusted")

    def test_schema_accepts_complete_and_degraded_outputs(self):
        validate = fastjsonschema.compile(json.loads((ROOT / "fusion-result.schema.json").read_text()))
        validate(assessed(Fusion(), physics(), ml()))
        validate(assessed(Fusion(), physics()))
        missing = assessed(Fusion(), None, ml())
        validate(missing)
        with self.assertRaises(fastjsonschema.JsonSchemaException):
            validate({**missing, "position_uncertainty_m": 1})


class Message:
    def __init__(self, topic, offset, payload):
        self._topic, self._offset, self._payload = topic, offset, payload

    def error(self):
        return None

    def topic(self):
        return self._topic

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def value(self):
        return json.dumps(self._payload).encode()


class KafkaTests(unittest.TestCase):
    def clients(self, history, failure=None):
        def produce(topic, *, key, value, on_delivery):
            self.assertEqual(topic, SETTINGS.output_topic)
            self.assertEqual(key, b"vehicle-a")
            history.append(("produce", json.loads(value)["eventId"]))
            producer.delivery = on_delivery

        def flush(_timeout):
            if failure == "pending":
                return 1
            if failure == "missing":
                return 0
            producer.delivery(KafkaError(KafkaError._TRANSPORT) if failure == "produce" else None, None)
            history.append(("ack",))
            return 0

        def commit(*, offsets, asynchronous):
            self.assertFalse(asynchronous)
            history.append(("commit", {(o.topic, o.partition): o.offset for o in offsets}))
            if failure == "commit":
                return [SimpleNamespace(error=KafkaError(KafkaError._TRANSPORT))]
            return offsets

        producer = SimpleNamespace(produce=produce, flush=flush)
        return SimpleNamespace(commit=commit), producer

    def test_unmatched_prefix_blocks_later_partition_offset_until_timeout_ack(self):
        timeline = []
        processor = Processor(*self.clients(timeline), SETTINGS)
        p, m = SETTINGS.physics_topic, SETTINGS.ml_topic
        processor.receive(Message(p, 9, physics("early")), 1)
        processor.receive(Message(p, 10, physics("matched", timestamp=101)), 1.1)
        self.assertEqual(timeline, [])
        processor.receive(Message(m, 4, ml("matched", timestamp=101)), 1.2)
        self.assertEqual(timeline, [("produce", "matched"), ("ack",), ("commit", {(m, 0): 5})])
        processor.tick(3)
        self.assertEqual(timeline[-3:], [("produce", "early"), ("ack",), ("commit", {(p, 0): 11})])
        self.assertEqual(processor.ledger.size, 0)

    def test_delivery_failure_prevents_any_offset_commit(self):
        for failure in ("produce", "missing", "pending"):
            timeline = []
            processor = Processor(*self.clients(timeline, failure), SETTINGS)
            processor.receive(Message(SETTINGS.ml_topic, 3, ml()), 1)
            with self.subTest(failure=failure), self.assertRaises(RuntimeError):
                processor.receive(Message(SETTINGS.physics_topic, 0, physics()), 1.1)
            self.assertFalse(any(step[0] == "commit" for step in timeline))
            self.assertEqual(processor.ledger.size, 2)

    def test_commit_failure_keeps_ledger_for_replay(self):
        timeline = []
        processor = Processor(*self.clients(timeline, "commit"), SETTINGS)
        processor.receive(Message(SETTINGS.ml_topic, 3, ml()), 1)
        with self.assertRaises(KafkaException):
            processor.receive(Message(SETTINGS.physics_topic, 0, physics()), 1.1)
        self.assertEqual([step[0] for step in timeline], ["produce", "ack", "commit"])
        self.assertEqual(processor.ledger.size, 2)

    def test_duplicate_flood_is_bounded_by_receipt_budget(self):
        timeline = []
        settings = Settings({}, max_pending=1, max_inflight=3)
        processor = Processor(*self.clients(timeline), settings)
        for i in range(15):
            processor.receive(Message(settings.physics_topic, i, physics()), 1)
            self.assertLessEqual(processor.ledger.size, 3)
        self.assertEqual([step for step in timeline if step[0] == "produce"], [("produce", "id")])

    def test_shutdown_leaves_unmatched_input_for_replay(self):
        stop = Event()
        polls = iter((Message(SETTINGS.physics_topic, 1, physics()), None))

        def poll(_timeout):
            message = next(polls)
            if message is None:
                stop.set()
            return message

        with patch("services.fusion.main.Consumer") as consumer_type, patch("services.fusion.main.Producer") as producer, patch(
            "services.fusion.main.monotonic", return_value=1
        ):
            client = consumer_type.return_value
            client.poll.side_effect = poll
            run(SETTINGS, stop)
        client.commit.assert_not_called()
        client.close.assert_called_once()
        producer.return_value.produce.assert_not_called()

    @patch("services.fusion.main.load_dotenv")
    def test_defaults_and_ground_truth_guard(self, _dotenv):
        env = {"KAFKA_BOOTSTRAP_SERVERS": "example.com:9092", "KAFKA_USERNAME": "fixture", "KAFKA_PASSWORD": "fixture"}
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(load_settings().group, "r3ge_fusion")
        with patch.dict("os.environ", {**env, "KAFKA_ML_RESULTS_TOPIC": "r3ge_ground_truth"}, clear=True):
            with self.assertRaises(ValueError):
                load_settings()


if __name__ == "__main__":
    unittest.main()
