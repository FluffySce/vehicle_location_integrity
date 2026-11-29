"""Offline checks for the committed Phase 8 evidence and metric policies."""
from collections import Counter
import gzip
import json
import unittest

from analyze import ROOT, evaluate, positions, predictions


class EvaluationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with gzip.open(ROOT / "dataset.json.gz", "rt") as stream:
            cls.data = json.load(stream)
        cls.rows = cls.data["rows"]
        cls.metrics = json.loads((ROOT / "metrics.json").read_text())

    def test_regenerate_metrics(self):
        self.assertEqual(evaluate(self.data["metadata"], self.rows), self.metrics)

    def test_unknown_and_warmup_are_not_negative(self):
        warmup = next(row for row in self.rows if row["ml"]["model_ready"] is False)
        self.assertIsNone(predictions(warmup)["Combined ML"])
        unknown = next(row for row in self.rows if row["fusion"]["integrity_status"] == "unknown")
        self.assertIsNone(predictions(unknown)["Fusion"])
        self.assertIs(predictions(unknown, include_unknown_fusion=True)["Fusion"], False)

    def test_comparison_denominators(self):
        for detector in self.metrics["detection"].values():
            self.assertEqual(sum(detector["confusion"].values()), self.metrics["detector_cohort"])
        common = sum(all(positions(row)) for row in self.rows)
        for method in self.metrics["localization"]["overall"]["common"].values():
            self.assertEqual(method["n"], common)

    def test_replay_preserves_events_and_timing(self):
        manifest = json.loads((ROOT / "replay" / "manifest.json").read_text())
        start = manifest["start_event_epoch"]
        with (ROOT / "replay" / "session.jsonl").open() as stream:
            replay = [json.loads(line) for line in stream]
        window = [row for row in self.rows if row["timestamp"] < start + 600 and row["fusion"]]
        self.assertEqual(len(replay), manifest["event_count"])
        self.assertEqual(len(replay), len(window))
        self.assertEqual(Counter(row["injected_anomaly"] for row in replay), manifest["labels"])
        self.assertEqual(sum(row["fusion"]["selected_position"] is None for row in replay), manifest["withheld"])
        for entry, source in zip(replay, window):
            self.assertEqual(entry["elapsed_s"], source["timestamp"] - start)
            self.assertEqual(entry["fusion"], source["fusion"])
            self.assertEqual(entry["ground_truth"], source["truth"])
