"""Compare v1.0 and the current physics estimator offline using the same events."""

import argparse
from collections import Counter
import json
import math
from pathlib import Path
import statistics
import subprocess
import sys
from types import ModuleType

from services.enrichment.simulation import destination, distance_m
from services.physics.config import FilterSettings
from services.physics.localization import Localizer
from services.physics.observation import Observation


BASELINE = "14e6bdb"
ROOT = Path(__file__).resolve().parents[1]
ORIGIN = (12.97, 77.59)


def baseline_module(name):
    """Load the committed baseline source without checking out a different branch."""
    path = f"services/physics/{name}.py"
    source = subprocess.check_output(["git", "show", f"{BASELINE}:{path}"], cwd=ROOT)
    module = ModuleType(f"baseline_physics_{name}")
    sys.modules[module.__name__] = module
    exec(compile(source, f"{BASELINE}:{path}", "exec"), module.__dict__)
    return module


def synthetic(bootstrap_error=False):
    for second in range(61 if bootstrap_error else 3601):
        true = destination(*ORIGIN, 0, 10 * second)
        anomaly = "normal"
        gps = true
        if bootstrap_error:
            if second == 0:
                gps = destination(*true, math.pi / 2, 800)
                anomaly = "offset"
        elif 60 <= second % 120 < 80:
            anomaly = "dropout" if second // 120 % 2 == 0 else "offset"
            gps = None if anomaly == "dropout" else destination(*true, math.pi / 2, 600)
        yield (
            {
                "eventId": f"synthetic:0:{second}",
                "vehicleId": "replay",
                "timestamp": 1795862700 + second,
                "gps": {"available": gps is not None, "lat": gps[0] if gps else None, "lon": gps[1] if gps else None},
                "motion": {"speed_mps": 10, "heading_deg": 0, "acceleration_mps2": 0, "yaw_rate_radps": 0},
            },
            true,
            anomaly,
        )


def capture_rows(directory):
    def load(topic):
        records = {}
        for line in (directory / f"{topic}.jsonl").read_text().splitlines():
            row = json.loads(line)["payload"]
            if row["eventId"] in records:
                raise ValueError(f"Duplicate eventId in {topic}")
            records[row["eventId"]] = row
        return records

    enriched = load("r3ge_enriched_telemetry")
    truth = load("r3ge_ground_truth")
    keys = sorted(enriched.keys() & truth.keys(), key=lambda key: (enriched[key]["vehicleId"], enriched[key]["timestamp"]))
    for key in keys:
        observation, label = enriched[key], truth[key]
        if (observation["vehicleId"], observation["timestamp"]) != (label["vehicleId"], label["timestamp"]):
            raise ValueError("Vehicle or timestamp mismatch in capture")
        yield observation, (label["position"]["lat"], label["position"]["lon"]), label["anomaly"]["type"]


def rmse(errors):
    return round(math.sqrt(statistics.mean(value ** 2 for value in errors)), 3) if errors else None


def summarize(engine, rows):
    normal, faulty = Counter(), Counter()
    normal_errors, normal_gps_errors, reanchors = [], [], []
    recovery_delays, pending, previous_kind = [], {}, {}
    for payload, truth, kind in rows:
        raw = json.dumps(payload).encode()
        obs = Observation.decode(raw, engine.settings.max_speed_mps)
        result = engine.process(obs)
        error = None
        if point := result["estimated_position"]:
            error = distance_m(truth, (point["lat"], point["lon"]))
        if result.get("recovery_status") == "reanchored":
            reanchors.append((kind, error))
        vehicle = obs.vehicle_id
        if kind == "normal":
            normal[result["gps_status"]] += 1
            if obs.fix:
                normal_gps_errors.append(distance_m(truth, obs.fix))
            if error is not None:
                normal_errors.append(error)
            if previous_kind.get(vehicle, "normal") != "normal":
                pending[vehicle] = obs.timestamp
            if result["gps_accepted"] and vehicle in pending:
                recovery_delays.append(obs.timestamp - pending.pop(vehicle))
        else:
            if obs.fix:
                faulty[result["gps_status"]] += 1
            pending.pop(vehicle, None)
        previous_kind[vehicle] = kind
    return {
        "normal_status": dict(normal),
        "normal_raw_gps_rmse_m": rmse(normal_gps_errors),
        "normal_estimate_rmse_m": rmse(normal_errors),
        "available_fault_status": dict(faulty),
        "reanchors": len(reanchors),
        "reanchors_on_faults": sum(kind != "normal" for kind, _ in reanchors),
        "reanchor_error_rmse_m": rmse([error for _, error in reanchors]),
        "post_fault_normal_runs_recovered": len(recovery_delays),
        "median_s_from_first_healthy_fix_to_acceptance": statistics.median(recovery_delays) if recovery_delays else None,
        "max_s_from_first_healthy_fix_to_acceptance": max(recovery_delays, default=None),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, help="directory containing the earlier enriched and truth JSONL snapshots")
    args = parser.parse_args()
    older_filter = baseline_module("localization").Localizer
    older_settings = baseline_module("config").FilterSettings
    scenarios = {
        "800_m_initial_position_error": list(synthetic(bootstrap_error=True)),
        "hour_with_30_faults": list(synthetic()),
    }
    if args.capture:
        scenarios["captured_telemetry_cold_start"] = list(capture_rows(args.capture))
    for scenario, rows in scenarios.items():
        comparison = {
            "events": len(rows),
            "v1.0": summarize(older_filter(older_settings()), rows),
            "v1.1": summarize(Localizer(FilterSettings()), rows),
        }
        print(json.dumps({scenario: comparison}, allow_nan=False))


if __name__ == "__main__":
    main()
