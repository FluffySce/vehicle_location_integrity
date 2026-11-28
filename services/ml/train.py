"""Train on synthetic normal observations and evaluate against isolated sequences."""

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import itertools
import json
from pathlib import Path
import random
import statistics
from time import perf_counter_ns

import joblib
import numpy as np
import sklearn
from sklearn.ensemble import IsolationForest
from sklearn.neural_network import MLPRegressor
from threadpoolctl import threadpool_limits

from services.enrichment.config import SimulationSettings, default_anomalies
from services.enrichment.simulation import Simulator
from services.ml.features import FEATURES, FEATURE_VERSION, FeatureExtractor, Observation
from services.ml.model import (
    DEFAULT_ARTIFACT, Inference, calibrated_scores, combine, fit_preprocessing, normalize, preprocess, raw_scores,
)


SPLITS = {
    "train": (1401, 24, 700),
    "validation": (2701, 12, 700),
    "test": (3901, 14, 700),
}
NORMAL_FPR_LIMIT = 0.10
GPS_DISAGREEMENT = (
    "wheel_speed_error_mps", "heading_error_rad", "gps_acceleration_error_mps2", "gps_turn_error_rad",
    "step_residual_sigma", "short_residual_sigma", "rolling_residual_sigma", "repeat_while_moving",
    "multiscale_residual_sigma", "coherent_drift_sigma", "lateral_residual_sigma", "low_motion_residual_sigma",
)


@dataclass(frozen=True)
class Row:
    event: Observation
    label: str | None
    physics_score: float | None = None
    physics_gps_accepted: bool | None = None


def synthetic(split):
    seed, vehicle_count, event_count = SPLITS[split]
    rng = random.Random(seed)
    for index in range(vehicle_count):
        vehicle_id = f"{split}-{index:02d}"
        defaults = SimulationSettings()
        options = default_anomalies() if split != "train" else {}
        if options:
            options["drift"] = replace(options["drift"], severity_m=rng.uniform(48, 100), duration_s=rng.randint(24, 38))
        noise = replace(defaults.noise, gps_m=rng.uniform(2.5, 3.5))
        simulator = Simulator(replace(defaults, seed=seed, noise=noise, anomalies=options))
        timestamp = 1790000000 + seed * 10000
        for step in range(event_count):
            timestamp += min(30, max(1, round(rng.expovariate(1 / 4.6))))
            enriched, truth = simulator.process({
                "eventId": f"{split}:{index}:{step}", "vehicleId": vehicle_id, "timestamp": timestamp,
            })
            yield Row(Observation.from_payload(enriched), truth["anomaly"]["type"])


def capture(directory):
    def load(name, optional=False):
        path = directory / f"{name}.jsonl"
        if optional and not path.exists():
            return {}
        result, conflicting = {}, set()
        for line in path.read_text().splitlines():
            payload = json.loads(line)["payload"]
            key = payload["eventId"]
            if key in result and result[key] != payload:
                conflicting.add(key)
            result[key] = payload
        return {key: item for key, item in result.items() if key not in conflicting}

    enriched = load("r3ge_enriched_telemetry")
    truth = load("r3ge_ground_truth")
    physics = load("r3ge_physics_results", optional=True)
    for item in sorted(enriched.values(), key=lambda row: (row["vehicleId"], row["timestamp"], row["eventId"])):
        key = item["eventId"]
        label, result = truth.get(key), physics.get(key)
        identity = item["vehicleId"], item["timestamp"]
        if label and (label["vehicleId"], label["timestamp"]) != identity:
            label = None
        if result and (
            (result["vehicleId"], result["timestamp"]) != identity
            or result.get("gps") != item["gps"]
            or "recovery_status" not in result
        ):
            result = None
        yield Row(Observation.from_payload(item), label["anomaly"]["type"] if label else None,
                  result["anomaly_score"] if result else None, result["gps_accepted"] if result else None)


def feature_matrix(rows):
    extractor = FeatureExtractor()
    scored, data, unavailable = [], [], []
    for row in rows:
        output = extractor.process(row.event)
        if output is not None and output.values is not None:
            scored.append(row)
            data.append(output.values)
            unavailable.append(output.gps_unavailable)
    return scored, np.array(data, dtype=float).reshape(-1, len(FEATURES)), np.array(unavailable, dtype=bool)


def rate(total, count):
    return round(count / total, 4) if total else None


def measures(labels, predictions):
    valid = np.array([label is not None for label in labels], dtype=bool)
    labels, predictions = np.asarray(labels)[valid], predictions[valid]
    positive = labels != "normal"
    tp = int(np.sum(positive & predictions))
    fp = int(np.sum(~positive & predictions))
    fn = int(np.sum(positive & ~predictions))
    tn = int(np.sum(~positive & ~predictions))
    return {
        "precision": rate(tp + fp, tp), "recall": rate(tp + fn, tp), "f1": rate(2 * tp + fp + fn, 2 * tp),
        "false_positive_rate": rate(fp + tn, fp), "confusion": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
        "by_type": {
            kind: {"detected": int(predictions[labels == kind].sum()), "events": int((labels == kind).sum())}
            for kind in sorted(set(labels)) if kind != "normal"
        },
    }


def choose_threshold(labels, scores):
    normal = labels == "normal"
    drift = labels == "drift"
    positive = ~normal
    best = None
    for threshold in np.linspace(0.68, 1.0, 129):
        flags = scores >= threshold
        if np.mean(flags[normal]) > NORMAL_FPR_LIMIT:
            continue
        tp, fp, fn = np.sum(flags & positive), np.sum(flags & normal), np.sum(~flags & positive)
        f2 = 5 * tp / max(1, 5 * tp + 4 * fn + fp)
        objective = 0.5 * f2 + 0.5 * float(np.mean(flags[drift]))
        candidate = (objective, f2, float(threshold))
        best = candidate if best is None else max(best, candidate)
    if best is None:
        raise ValueError("Unable to calibrate within the normal false-positive budget")
    return best


def train(training, validation):
    rows, matrix, _ = feature_matrix(training)
    if not rows or {row.label for row in rows} != {"normal"}:
        raise ValueError("Fit expects exclusively normal training rows")
    preprocessing = fit_preprocessing(matrix)
    samples = preprocess(matrix, preprocessing)
    columns = [FEATURES.index(name) for name in GPS_DISAGREEMENT]
    forest = IsolationForest(n_estimators=80, max_samples=256, random_state=413, n_jobs=1).fit(samples[:, columns])
    autoencoder = MLPRegressor(
        hidden_layer_sizes=(18, 5, 18), activation="tanh", random_state=671,
        alpha=0.001, batch_size=128, max_iter=180, n_iter_no_change=15,
    ).fit(samples, samples)
    artifact = {
        "feature_version": FEATURE_VERSION, "features": FEATURES,
        "sklearn_version": sklearn.__version__, "numpy_version": np.__version__,
        "preprocessing": preprocessing, "forest": forest, "autoencoder": autoencoder,
        "deviation_thresholds": np.nanquantile(matrix, 0.99, axis=0),
        "forest_columns": columns,
        "reconstruction_weights": [3 if name in GPS_DISAGREEMENT[-4:] else 1 for name in FEATURES],
    }
    val_rows, val_matrix, unavailable = feature_matrix(validation)
    labels = np.array([row.label for row in val_rows])
    raw = raw_scores(artifact, val_matrix)
    normalized = []
    for name, scores in zip(("forest", "autoencoder"), raw):
        reference = np.sort(scores[labels == "normal"])
        artifact[f"{name}_reference"] = reference
        normalized.append(normalize(scores, reference))
    forest_scores, autoencoder_scores = normalized
    thresholds = {
        name: choose_threshold(labels, scores)[-1]
        for name, scores in zip(("forest", "autoencoder"), normalized)
    }
    def mixture(weight):
        score = combine(forest_scores, autoencoder_scores, unavailable, weight)
        return choose_threshold(labels, score), weight

    criterion, weight = max(mixture(weight) for weight in (0.91, 0.93, 0.95, 0.97, 0.99, 1.0))
    thresholds["combined"] = criterion[-1]
    artifact["autoencoder_weight"], artifact["thresholds"] = weight, thresholds
    return artifact


def episode_latency(rows, predictions):
    groups = defaultdict(list)
    for row in rows:
        groups[row.event.vehicle_id].append(row)
    delays, episodes = defaultdict(list), Counter()
    for vehicle in groups.values():
        runs = [(kind, list(group)) for kind, group in itertools.groupby(vehicle, key=lambda row: row.label)]
        for index, (kind, run) in enumerate(runs):
            # Exclude left-censored episodes and episodes adjacent to an unknown label.
            if kind in (None, "normal") or index == 0 or runs[index - 1][0] is None:
                continue
            episodes[kind] += 1
            onset = run[0].event.timestamp
            for row in run:
                if predictions.get(row.event.event_id, False):
                    delays[kind].append(row.event.timestamp - onset)
                    break
    by_type = {
        kind: {
            "detected": len(delays[kind]), "episodes": total,
            "median_delay_s": statistics.median(delays[kind]) if delays[kind] else None,
        }
        for kind, total in sorted(episodes.items())
    }
    all_delays = [delay for values in delays.values() for delay in values]
    return {
        "all": {
            "detected": len(all_delays), "episodes": sum(episodes.values()),
            "median_delay_s": statistics.median(all_delays) if all_delays else None,
        },
        **by_type,
    }


def dataset_stats(rows):
    times = [row.event.timestamp for row in rows]
    return {
        "events": len(rows), "vehicles": len({row.event.vehicle_id for row in rows}),
        "labels": dict(Counter(row.label or "unmatched" for row in rows)),
        "event_window_utc": [datetime.fromtimestamp(t, timezone.utc).isoformat() for t in (min(times), max(times))],
    }


def evaluate(artifact, rows):
    ready, matrix, unavailable = feature_matrix(rows)
    labels = [row.label for row in ready]
    results = {"dataset": dataset_stats(rows), "scored": len(ready), "scored_labeled": sum(label is not None for label in labels)}
    scores = calibrated_scores(artifact, matrix, unavailable)
    for name, score in zip(("forest", "autoencoder", "combined"), scores):
        flags = score >= artifact["thresholds"][name]
        results[name] = measures(labels, flags)
        results[name]["episode_latency"] = episode_latency(rows, dict(zip((row.event.event_id for row in ready), flags)))
    comparable = [i for i, row in enumerate(ready) if row.label is not None and row.physics_score is not None]
    if comparable:
        common_labels = [ready[i].label for i in comparable]
        results["physics_comparison"] = {
            "events": len(comparable),
            "physics_score_at_0_5": measures(common_labels, np.array([ready[i].physics_score >= 0.5 for i in comparable])),
            "combined": measures(common_labels, scores[2][comparable] >= artifact["thresholds"]["combined"]),
        }
        available_drift = [i for i in comparable if ready[i].label == "drift" and ready[i].event.position is not None]
        results["physics_comparison"]["drift_rejected"] = {
            "available_drift": len(available_drift),
            "physics": sum(not ready[i].physics_gps_accepted for i in available_drift),
            "combined_ml_flagged": int(sum(scores[2][i] >= artifact["thresholds"]["combined"] for i in available_drift)),
            "ml_flagged_physics_accepted": int(sum(
                ready[i].physics_gps_accepted and scores[2][i] >= artifact["thresholds"]["combined"] for i in available_drift
            )),
        }
    return results


def latency(artifact, rows):
    inference = Inference(artifact)
    timings, examples = [], {}
    for row in rows:
        start = perf_counter_ns()
        result = inference.process(row.event)
        elapsed = perf_counter_ns() - start
        if result is None:
            continue
        category = "anomaly" if result["is_anomaly"] else "normal" if result["model_ready"] else "warmup"
        examples.setdefault(category, result)
        if result["model_ready"]:
            timings.append(elapsed / 1e6)
        if len(timings) >= 500:
            break
    return {
        "n": len(timings), "median_ms": statistics.median(timings), "p95_ms": float(np.quantile(timings, 0.95)),
        "examples": examples,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, default=DEFAULT_ARTIFACT)
    parser.add_argument("--capture", type=Path, help="optional held-out local JSONL snapshot")
    args = parser.parse_args()
    training, validation, test = (list(synthetic(split)) for split in SPLITS)
    with threadpool_limits(limits=1):
        artifact = train(training, validation)
        args.artifact.parent.mkdir(parents=True, exist_ok=True)
        joblib.dump(artifact, args.artifact, compress=3)
        report = {
            "artifact_bytes": args.artifact.stat().st_size,
            "autoencoder_weight": artifact["autoencoder_weight"], "thresholds": artifact["thresholds"],
            "training": dataset_stats(training), "validation": evaluate(artifact, validation),
            "synthetic_test": evaluate(artifact, test), "inference": latency(artifact, test),
        }
        if args.capture:
            report["live_holdout"] = evaluate(artifact, list(capture(args.capture)))
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
