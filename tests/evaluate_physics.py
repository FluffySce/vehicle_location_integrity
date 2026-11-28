"""Evaluate the physics transform against Phase 3 simulation offline."""

import argparse
from dataclasses import replace
from itertools import accumulate, cycle, islice
import json
import math
import statistics

from services.enrichment.config import AnomalySettings, SimulationSettings
from services.enrichment.simulation import Simulator, distance_m
from services.physics.config import FilterSettings
from services.physics.localization import Localizer
from services.physics.observation import Observation


START_EPOCH = 1795862733
FAULT_START = 30
FAULT_DURATION = 20
SCENARIOS = {
    "normal": None,
    "spoof": 150,
    "drift": 80,
    "dropout": None,
    "freeze": None,
    "excessive_noise": 35,
}


def position(point):
    return point["lat"], point["lon"]


def rmse(errors):
    return math.sqrt(statistics.mean(error * error for error in errors)) if errors else None


def run_scenario(kind, offsets=range(70), window=(FAULT_START, FAULT_START + FAULT_DURATION)):
    simulator = Simulator(replace(SimulationSettings(), anomalies={}, anomaly_cooldown_s=120))
    localizer = Localizer(FilterSettings())
    gps_errors, estimate_errors, paired_estimate_errors = [], [], []
    example = None
    rejected = 0
    for second in offsets:
        if second == FAULT_START and kind != "normal":
            spec = AnomalySettings(1, FAULT_DURATION, SCENARIOS[kind])
            simulator.settings = replace(simulator.settings, anomalies={kind: spec})
        source = {
            "eventId": f"r3ge_vehicle_telematics:0:{second}",
            "vehicleId": "evaluation-01",
            "timestamp": START_EPOCH + second,
            "synthetic": True,
            "source": {"topic": "r3ge_vehicle_telematics", "partition": 0, "offset": second},
        }
        enriched, truth = simulator.process(source)
        observation = Observation.decode(json.dumps(enriched).encode(), localizer.settings.max_speed_mps)
        result = localizer.process(observation)
        if window[0] <= second < window[1]:
            assert truth["anomaly"]["type"] == kind
            reference = position(truth["position"])
            error = distance_m(reference, position(result["estimated_position"]))
            estimate_errors.append(error)
            if observation.fix is not None:
                gps_errors.append(distance_m(reference, observation.fix))
                paired_estimate_errors.append(error)
            rejected += result["gps_status"] == "rejected"
            if example is None:
                example = result
    return {
        "events": len(estimate_errors),
        "gps_available": len(gps_errors),
        "gps_rejected": rejected,
        "raw_gps_rmse_m": rmse(gps_errors),
        "paired_estimate_rmse_m": rmse(paired_estimate_errors),
        "all_estimate_rmse_m": rmse(estimate_errors),
    }, example


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--example", action="store_true", help="also print a rejected GPS jump result")
    args = parser.parse_args()
    reports = {kind: run_scenario(kind) for kind in SCENARIOS}
    irregular = list(accumulate(islice(cycle((1, 4, 3, 8, 2, 5, 1, 3, 10, 2, 4)), 149), initial=0))
    reports["normal_irregular"] = run_scenario("normal", irregular, (0, irregular[-1] + 1))
    print(json.dumps({kind: report for kind, (report, _) in reports.items()}, indent=2, allow_nan=False))
    if args.example:
        print(json.dumps(reports["spoof"][1], indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
