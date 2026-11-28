"""Evaluate frozen fusion policies offline on synthetic and captured engine results."""

import argparse
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import datetime, timezone
import itertools
import json
import math
from pathlib import Path
import random
import statistics
from time import perf_counter_ns

from threadpoolctl import threadpool_limits

from services.enrichment.config import SimulationSettings, default_anomalies
from services.enrichment.simulation import Simulator, distance_m
from services.fusion.join import Joiner, Receipt, identity
from services.fusion.policy import DEFAULT_PROFILE, PROFILES, Fusion
from services.ml.features import Observation as MLObservation
from services.ml.model import Inference, load_artifact
from services.physics.config import FilterSettings
from services.physics.localization import Localizer
from services.physics.observation import Observation as PhysicsObservation


def synthetic(split):
    seed, vehicles, count = (42057, 6, 280) if split == "calibration" else (65071, 8, 340)
    rng = random.Random(seed)
    physics, ml = Localizer(FilterSettings()), Inference(load_artifact())
    inputs, labels, raw = [], {}, {}
    for index in range(vehicles):
        vehicle = f"{split}-{seed}-{index}"
        faults = default_anomalies()
        faults["drift"] = replace(faults["drift"], severity_m=rng.uniform(50, 100), duration_s=rng.randint(24, 40))
        simulator = Simulator(replace(SimulationSettings(), seed=seed, anomalies=faults))
        timestamp = (1795864000 if split == "calibration" else 1795964000) + index
        for i in range(count):
            timestamp += min(35, max(1, round(rng.expovariate(1 / 4.6))))
            if i == 20:
                timestamp += 55
            event = {"eventId": f"{split}:{index}:{i}", "vehicleId": vehicle, "timestamp": timestamp}
            enriched, truth = simulator.process(event)
            key = event["eventId"]
            labels[key], raw[key] = truth, enriched
            results = (
                ("physics", physics.process(PhysicsObservation.decode(json.dumps(enriched).encode(), 55))),
                ("ml", ml.process(MLObservation.from_payload(enriched))),
            )
            inputs.extend((timestamp + rng.uniform(0.01, 0.22), side, result) for side, result in results)
    return inputs, labels, raw


def capture(directory):
    def read(topic):
        retained, conflicts = {}, set()
        for line in (directory / f"r3ge_{topic}.jsonl").read_text().splitlines():
            item = json.loads(line)
            key = item["payload"]["eventId"]
            if key in retained and retained[key]["payload"] != item["payload"]:
                conflicts.add(key)
            retained[key] = item
        return {key: item for key, item in retained.items() if key not in conflicts}

    p, m = read("physics_results"), read("ml_results")
    p = {key: item for key, item in p.items() if "recovery_status" in item["payload"]}
    raw, truth = ({key: item["payload"] for key, item in read(name).items()}
                  for name in ("enriched_telemetry", "ground_truth"))
    inputs = [(item["broker_time_ms"] / 1000, side, item["payload"])
              for side, items in (("physics", p), ("ml", m)) for item in items.values()]
    return inputs, truth, raw


def summary(values):
    if not values:
        return None
    ordered = sorted(values)
    return {
        "median": round(statistics.median(ordered), 4),
        "p95": round(statistics.quantiles(ordered, n=20, method="inclusive")[-1] if len(ordered) > 1 else ordered[0], 4),
        "max": round(ordered[-1], 4),
    }


def replay(inputs, profile, stress=False):
    joiner, fusion = Joiner(2, 1024), Fusion(profile)
    outputs, timings = {}, []
    rng = random.Random(812)

    def emit(joined):
        started = perf_counter_ns()
        result = fusion.process(joined)
        timings.append((perf_counter_ns() - started) / 1e6)
        key = result["eventId"]
        joiner.acknowledged(key, joined)
        outputs[key] = result

    timeline = []
    input_identities = defaultdict(dict)
    for now, side, payload in inputs:
        roll = rng.random() if stress else 1
        if roll < 0.01:
            continue
        timeline.append((now + (3 if roll < 0.02 else 0), side, payload))
        input_identities[payload["eventId"]][side] = identity(payload)
    for now, side, payload in sorted(timeline, key=lambda row: (row[0], row[1], row[2]["eventId"])):
        for joined in joiner.expire(now):
            emit(joined)
        for joined in joiner.add(side, payload, Receipt(0), now):
            emit(joined)
    while joiner.pending:
        expiry = next(iter(joiner.pending.values())).first_seen + joiner.timeout_s + 0.000001
        for joined in joiner.expire(expiry):
            emit(joined)
    matched = [r["join_wait_ms"] for r in outputs.values() if r["join_status"] == "matched"]
    known_pairs = sum(parts.get("physics") == parts.get("ml") and len(parts) == 2
                      for parts in input_identities.values())
    return outputs, {
        "input_records": len(timeline), "unique_input_ids": len(input_identities),
        "identity_compatible_pairs": known_pairs, "matched_of_compatible_pairs": ratio(len(matched), known_pairs),
        "outputs": len(outputs), "modes": dict(Counter(r["fusion_mode"] for r in outputs.values())),
        "join_status": dict(Counter(r["join_status"] for r in outputs.values())),
        "matched_sync_wait_ms": summary(matched), "policy_processing_ms": summary(timings),
    }


def ratio(n, d):
    return round(n / d, 5) if d else None


def detector_metrics(evaluation, detect):
    types, hits, confusion = Counter(), Counter(), Counter()
    detected, episodes = defaultdict(list), Counter()
    grouped = defaultdict(list)
    for out, label, _ in evaluation:
        kind = label["anomaly"]["type"]
        alarm = bool(detect(out))
        types[kind] += 1
        hits[kind] += alarm
        key = ("t" if alarm == (kind != "normal") else "f") + ("p" if alarm else "n")
        confusion[key] += 1
        grouped[out["vehicleId"]].append((out, kind, alarm))
    for rows in grouped.values():
        ordered = sorted(rows, key=lambda r: r[0]["timestamp"])
        for index, (kind, group) in enumerate(itertools.groupby(ordered, key=lambda r: r[1])):
            run = list(group)
            if kind != "normal" and index:
                episodes[kind] += 1
                if first := next((r for r in run if r[2]), None):
                    detected[kind].append(first[0]["timestamp"] - run[0][0]["timestamp"])
    tp, fp, fn, tn = (confusion[k] for k in ("tp", "fp", "fn", "tn"))
    all_delays = [delay for values in detected.values() for delay in values]
    return {
        "precision": ratio(tp, tp + fp), "recall": ratio(tp, tp + fn), "f1": ratio(2 * tp, 2 * tp + fp + fn),
        "false_positive_rate": ratio(fp, fp + tn), "confusion": dict(confusion),
        "by_type": {kind: [hits[kind], total] for kind, total in sorted(types.items()) if kind != "normal"},
        "total_episode_delay_s": {"detected": len(all_delays), "episodes": sum(episodes.values()), "seconds": summary(all_delays)},
        "episode_delay_s": {
            kind: {"detected": len(detected[kind]), "episodes": total, "seconds": summary(detected[kind])}
            for kind, total in sorted(episodes.items())
        },
    }


def location_stats(evaluation, common=False):
    errors = defaultdict(list)
    for out, label, raw in evaluation:
        gps = raw.get("gps", {})
        positions = {
            "raw_gps": gps if gps.get("available") and gps.get("lat") is not None and gps.get("lon") is not None else None,
            "physics": out["evidence"]["physics_estimated_position"], "fusion": out["selected_position"],
        }
        if common and not all(positions.values()):
            continue
        truth = label["position"]["lat"], label["position"]["lon"]
        for method, candidate in positions.items():
            if candidate is not None:
                errors[method].append(distance_m(truth, (candidate["lat"], candidate["lon"])))
    return {
        method: {
            "n": len(errors[method]), "coverage": ratio(len(errors[method]), len(evaluation)),
            "rmse_m": round(math.sqrt(statistics.mean(x*x for x in errors[method])), 3) if errors[method] else None,
            "errors_m": summary(errors[method]),
        }
        for method in ("raw_gps", "physics", "fusion")
    }


def evaluate(inputs, labels, raw, profile, stress=False):
    outputs, transport = replay(inputs, profile, stress)
    rows = [(out, labels[key], raw[key]) for key, out in outputs.items() if key in labels and key in raw
            and identity(out) == identity(labels[key]) == identity(raw[key])]
    matched = [r for r in rows if r[0]["fusion_mode"] == "combined"]
    detectors = {
        "physics": lambda x: (x["evidence"]["physics_anomaly_score"] or 0) >= 0.5,
        "ml": lambda x: x["evidence"]["ml_model_ready"] and x["evidence"]["ml_is_anomaly"],
        "naive_or": lambda x: (x["evidence"]["physics_anomaly_score"] or 0) >= 0.5 or (
            x["evidence"]["ml_model_ready"] and x["evidence"]["ml_is_anomaly"]
        ),
        "fusion": lambda x: x["is_anomaly"],
    }
    phases = defaultdict(list)
    rank = Counter()
    generated = inputs and inputs[0][2]["eventId"].startswith(("calibration:", "test:"))
    for row in sorted(rows, key=lambda r: (r[0]["vehicleId"], r[0]["timestamp"])):
        out = row[0]
        vehicle = out["vehicleId"]
        rank[vehicle] += 1
        ev = out["evidence"]
        if ev["physics_gps_status"] == "bootstrap_unverified" or (generated and rank[vehicle] <= 5):
            phase = "startup"
        elif ev["physics_estimate_stale"] or ev["physics_recovery_status"] in {"searching", "collecting", "reanchored"}:
            phase = "recovery"
        else:
            phase = "tracking"
        phases[phase].append(row)
    timestamps = [out["timestamp"] for out, _, _ in rows]
    return {
        "events": len(rows), "matched_evaluation": len(matched),
        "event_window_utc": [datetime.fromtimestamp(x, timezone.utc).isoformat() for x in (min(timestamps), max(timestamps))],
        "vehicles": len(rank), "event_types": dict(Counter(label["anomaly"]["type"] for _, label, _ in matched)),
        "transport": transport,
        "detection_matched": {name: detector_metrics(matched, flag) for name, flag in detectors.items()},
        "localization_full": location_stats(rows), "localization_common": location_stats(rows, common=True),
        "localization_by_phase": {name: {"events": len(group), **location_stats(group)} for name, group in phases.items()},
        "example": next((r[0] for r in matched if r[1]["anomaly"]["type"] == "drift" and r[0]["is_anomaly"]), None),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path)
    parser.add_argument("--calibration-only", action="store_true")
    args = parser.parse_args()
    with threadpool_limits(limits=1):
        calibration = synthetic("calibration")
        candidates = {}
        for profile in PROFILES:
            results = evaluate(*calibration, profile)["detection_matched"]
            fusion = results["fusion"]
            drift = ratio(*fusion["by_type"]["drift"])
            objective = fusion["f1"] + 0.25 * drift - 0.35 * fusion["false_positive_rate"]
            candidates[profile] = {"objective": round(objective, 5), "metrics": fusion}
        chosen = max(candidates, key=lambda key: candidates[key]["objective"])
        report = {"calibration": candidates, "calibration_winner": chosen, "runtime_profile": DEFAULT_PROFILE}
        if not args.calibration_only:
            if chosen != DEFAULT_PROFILE:
                raise ValueError("Freeze the calibration winner in the runtime before running held-out evaluation")
            test = synthetic("test")
            report["synthetic_test"] = evaluate(*test, DEFAULT_PROFILE)
            report["synthetic_join_stress"] = evaluate(*test, DEFAULT_PROFILE, stress=True)["transport"]
            if args.capture:
                report["live_collected"] = evaluate(*capture(args.capture), DEFAULT_PROFILE)
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
