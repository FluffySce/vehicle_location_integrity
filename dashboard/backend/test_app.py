import copy
import json
from pathlib import Path
import time
import unittest
from unittest.mock import patch
import asyncio

from fastapi.testclient import TestClient

from dashboard.backend import app as module


def sample():
    return json.loads(Path(__file__).with_name("test_fixture.json").read_text())


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.original = module.store
        self.store = module.Store(history_limit=2, max_vehicles=2, stale_seconds=30)
        module.store = self.store
        self.event = sample()

    def tearDown(self):
        module.store = self.original

    def test_schema_duplicate_order_history_and_missing_position(self):
        event = copy.deepcopy(self.event)
        self.assertTrue(self.store.ingest(event, "fusion", 100))
        self.assertFalse(self.store.ingest(event, "fusion", 101))
        older = {**event, "eventId": "older", "timestamp": event["timestamp"] - 1}
        self.assertFalse(self.store.ingest(older, "fusion", 102))
        invalid = {**event, "eventId": "invalid", "gps_trust_score": 4}
        with self.assertRaises(ValueError):
            self.store.ingest(invalid, "fusion", 103)
        for i in (1, 2, 3):
            newer = {**event, "eventId": str(i), "timestamp": event["timestamp"] + i,
                     "selected_position": None, "position_source": "unavailable",
                     "position_uncertainty_m": None, "localization_confidence": "unavailable"}
            self.store.ingest(newer, "fusion", 100+i)
        self.assertEqual(len(self.store.history[event["vehicleId"]]), 2)
        self.assertIsNone(self.store.latest[event["vehicleId"]]["event"]["selected_position"])
        self.assertEqual(self.store.metrics(120)["active_vehicles"], 1)
        self.assertEqual(self.store.metrics(140)["active_vehicles"], 0)

    def test_evaluation_matches_identity_and_calculates_common_coverage(self):
        event = copy.deepcopy(self.event)
        self.store.ingest(event, "fusion", time.time())
        truth = {"eventId": event["eventId"], "vehicleId": event["vehicleId"], "timestamp": event["timestamp"],
                 "synthetic": True, "source": {"topic": "x", "partition": 0, "offset": 1},
                 "position": event["selected_position"], "speed_mps": 0, "heading_deg": 0,
                 "acceleration_mps2": 0, "yaw_rate_radps": 0,
                 "anomaly": {"type": "spoof", "active": True, "severity_m": 1}}
        self.store.ingest(truth, "truth")
        result = self.store.evaluation()
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["individual"]["fusion"]["rmse_m"], 0)
        self.assertEqual(result["recall"], 1)
        self.assertEqual(result["common_count"], 1)

    def test_websocket_snapshot_and_rest(self):
        self.store.ingest(self.event, "fusion", time.time())
        async def idle():
            await asyncio.Event().wait()
        with patch.object(module, "kafka_loop", new=idle), TestClient(module.app) as client:
            self.assertEqual(client.get("/api/vehicles").status_code, 200)
            with client.websocket_connect("/ws/live") as ws:
                self.assertEqual(ws.receive_json()["type"], "snapshot")
                newer = {**self.event, "eventId": "next", "timestamp": self.event["timestamp"]+1}
                self.store.ingest(newer, "fusion")
                ws.send_text("ping")
                self.assertEqual(ws.receive_json()["vehicles"][0]["event"]["eventId"], "next")


if __name__ == "__main__":
    unittest.main()
