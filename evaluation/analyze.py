"""Project a private Kafka capture into a compact, reproducible evaluation dataset."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
import gzip
import itertools
import json
import math
from pathlib import Path
import statistics as stats

from fastjsonschema import compile as compile_schema

ROOT = Path(__file__).parent
CATEGORIES = ("normal", "drift", "spoof", "freeze", "excessive_noise", "dropout")
DETECTORS = ("Physics", "Isolation Forest", "Autoencoder", "Combined ML", "Fusion")
METHODS = ("Raw GPS", "Physics", "Fusion")
SCHEMAS = {"raw": "vehicle-telemetry", "enriched": "enriched-telemetry", "truth": "ground-truth",
           "physics": "physics-result", "ml": "ml-result", "fusion": "fusion-result"}
ML_THRESHOLD = 0.9025000000000001  # Committed artifact used by ML v1.0, verified during capture.


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def identity(event):
    return event["vehicleId"], event["timestamp"]


def project(directory):
    manifest = json.loads((directory / "manifest.json").read_text())
    manifest["capture_seconds"] = (datetime.fromisoformat(manifest["finished_at"]) -
                                   datetime.fromisoformat(manifest["started_at"])).total_seconds()
    streams, audit = {}, {}
    for name, schema in SCHEMAS.items():
        validate = compile_schema(json.loads((ROOT.parent / f"{schema}.schema.json").read_text()))
        table, counts, conflicts = {}, Counter(), set()
        topic = manifest["topics"].get(name, {}).get("topic")
        for line in (directory / f"{name}.jsonl").open():
            record = json.loads(line)
            event = record["payload"]
            try:
                validate(event)
                key = (f"{topic}:{record['partition']}:{record['offset']}" if name == "raw" else event["eventId"])
            except (ValueError, KeyError):
                counts["schema_invalid"] += 1
                continue
            if key in table:
                counts["duplicates"] += 1
                if table[key] != event:
                    conflicts.add(key)
            else:
                table[key] = event
            if name == "fusion":
                counts[f"kafka_timestamp_type_{record['timestamp_type']}"] += 1
        for key in conflicts:
            table.pop(key)
        for field in ("duplicates", "schema_invalid"):
            counts.setdefault(field, 0)
        counts["conflicting_ids"] = len(conflicts)
        counts["distinct_valid_ids"] = len(table)
        streams[name], audit[name] = table, dict(counts)
    common = set.intersection(*(set(s) for s in streams.values()))
    for name, stream in streams.items():
        audit[name]["not_in_six_stream_intersection"] = len(stream.keys() - common)
        audit[name]["per_vehicle"] = dict(Counter(e["vehicleId"] for e in stream.values()))
    rows = []
    identity_conflicts = 0
    for key in set.union(*(set(s) for s in streams.values())):
        records = {name: stream[key] for name, stream in streams.items() if key in stream}
        identities = {identity(event) for event in records.values()}
        if len(identities) != 1:
            identity_conflicts += 1
            continue
        vehicle, timestamp = identities.pop()
        raw = records.get("enriched", {}).get("gps")
        truth, physics, ml, fusion = (records.get(name, {}) for name in ("truth", "physics", "ml", "fusion"))
        rows.append({"eventId": key, "vehicleId": vehicle, "timestamp": timestamp,
                     "sources": sorted(records), "raw_gps": raw if raw and raw["available"] else None,
                     "truth": truth.get("position"), "anomaly": truth.get("anomaly", {}).get("type"),
                     "physics": {k: physics.get(k) for k in ("estimated_position", "anomaly_score", "gps_status",
                         "estimate_stale", "recovery_status", "position_confidence", "time_since_last_accepted_gps_s")},
                     "ml": {k: ml.get(k) for k in ("isolation_forest_score", "autoencoder_score", "anomaly_score",
                         "model_ready", "is_anomaly")}, "fusion": fusion or None})
    rows.sort(key=lambda r: (r["timestamp"], r["vehicleId"], r["eventId"]))
    return {"capture": manifest, "audit": audit, "identity_conflicts": identity_conflicts}, rows


def summary(values):
    if not values:
        return {"n": 0, **dict.fromkeys(("mean", "rmse", "median", "p95", "max"))}
    return {"n": len(values), "mean": stats.mean(values), "rmse": math.sqrt(stats.mean(v*v for v in values)),
            "median": stats.median(values), "p95": stats.quantiles(values, n=20, method="inclusive")[-1]
            if len(values) > 1 else values[0], "max": max(values)}


def ratio(n, d):
    return n/d if d else None


def distance(a, b):
    if not a or not b:
        return None
    lat1, lat2 = map(math.radians, (a["lat"], b["lat"]))
    dl = math.radians(a["lon"] - b["lon"])
    h = math.sin((lat1-lat2)/2)**2 + math.cos(lat1)*math.cos(lat2)*math.sin(dl/2)**2
    return 12742017.6 * math.asin(math.sqrt(min(1, h)))


def predictions(r, include_unknown_fusion=False):
    p, m, f = r["physics"], r["ml"], r["fusion"] or {}
    ready = m["model_ready"] is True
    return dict(zip(DETECTORS, (
        p["anomaly_score"] >= .5 if p["anomaly_score"] is not None else None,
        m["isolation_forest_score"] >= ML_THRESHOLD if ready and m["isolation_forest_score"] is not None else None,
        m["autoencoder_score"] >= ML_THRESHOLD if ready and m["autoencoder_score"] is not None else None,
        m["is_anomaly"] if ready else None,
        f.get("is_anomaly") if include_unknown_fusion or f.get("integrity_status") != "unknown" else None,
    )))


def positions(r):
    return (r["raw_gps"], r["physics"]["estimated_position"], (r["fusion"] or {}).get("selected_position"))


def phase(r):
    p = r["physics"]
    if p["position_confidence"] in {"bootstrap_unverified", "uninitialized"}:
        return "startup"
    if p["estimate_stale"] or p["recovery_status"] in {"searching", "collecting", "reanchored"}:
        return "recovery"
    return "steady_state" if p["recovery_status"] == "tracking" else "unknown"


def localization(rows):
    common = [r for r in rows if all(positions(r))]
    def measure(cohort):
        return {name: {**summary([e for r in cohort if (e := distance(positions(r)[i], r["truth"])) is not None]),
                          "coverage": ratio(sum(positions(r)[i] is not None for r in cohort), len(cohort))}
                for i, name in enumerate(METHODS)}
    return {"events": len(rows), "common_events": len(common), "independent": measure(rows), "common": measure(common)}


def detector_metrics(readings, episodes, flag):
    tp = sum(label and detected for label, detected in readings)
    fp = sum(not label and detected for label, detected in readings)
    fn = sum(label and not detected for label, detected in readings)
    tn = sum(not label and not detected for label, detected in readings)
    delays = {}
    for category, runs in episodes.items():
        delays[category] = []
        for run in runs:
            hit = next((r for r in run if flag(r)), None)
            if hit:
                delays[category].append(hit["timestamp"] - run[0]["timestamp"])
    all_delays = list(itertools.chain.from_iterable(delays.values()))
    return {"precision": ratio(tp, tp+fp), "recall": ratio(tp,tp+fn),
            "f1": ratio(2*tp,2*tp+fp+fn), "fpr": ratio(fp,fp+tn),
            "confusion": {"tn":tn,"fp":fp,"fn":fn,"tp":tp},
            "episodes": sum(map(len, episodes.values())), "episodes_detected": len(all_delays),
            "latency_s": summary(all_delays)}


def evaluate(meta, rows):
    aligned = [r for r in rows if len(r["sources"]) == 6 and r["anomaly"] in CATEGORIES]
    scored = [r for r in aligned if None not in predictions(r).values()]
    deployed_flag = [r for r in aligned if None not in predictions(r, True).values()]
    excluded = {m: sum(predictions(r)[m] is None for r in aligned) for m in DETECTORS}
    series = defaultdict(list)
    for r in rows:
        series[r["vehicleId"]].append(r)
    scored_ids = {r["eventId"] for r in scored}
    episodes = {k: [] for k in CATEGORIES[1:]}
    recovery = Counter()
    durations, anchor_errors = [], []
    for vehicle in series.values():
        runs = [list(run) for _, run in itertools.groupby(vehicle, key=lambda r: r["anomaly"])]
        for i, run in enumerate(runs):
            kind = run[0]["anomaly"]
            if kind in episodes and 0 < i < len(runs)-1 and runs[i-1][0]["anomaly"] and runs[i+1][0]["anomaly"]:
                if all(r["eventId"] in scored_ids for r in run):
                    episodes[kind].append(run)
                else:
                    recovery["fault_episodes_excluded_incomplete_scores"] += 1
            elif kind in episodes:
                recovery["fault_episodes_censored"] += 1
        start = None
        for i, r in enumerate(vehicle):
            status = r["physics"]["recovery_status"]
            if status in {"searching", "collecting"}:
                if start is None:
                    start = r["timestamp"], i == 0 or vehicle[i-1]["physics"]["recovery_status"] is None
            elif status == "reanchored":
                error = distance(r["physics"]["estimated_position"], r["truth"])
                if error is not None:
                    anchor_errors.append(error)
                recovery["reanchors_during_anomaly"] += r["anomaly"] in CATEGORIES[1:]
                if start and not start[1]:
                    recovery["completed"] += 1
                    durations.append(r["timestamp"] - start[0])
                else:
                    recovery["left_censored_reanchors"] += 1
                start = None
            elif start:
                outcome = ("interrupted_unknown" if status is None else
                           "left_censored_without_reanchor" if start[1] else "ended_without_reanchor")
                recovery[outcome] += 1
                start = None
        if start:
            recovery["open_at_end"] += 1

    detection, flag_only = {}, {}
    for name in DETECTORS:
        detection[name] = detector_metrics([(r["anomaly"] != "normal", predictions(r)[name]) for r in scored],
                                           episodes, lambda r: predictions(r)[name])
        flag_only[name] = detector_metrics(
            [(r["anomaly"] != "normal", predictions(r, True)[name]) for r in deployed_flag], {}, None)
        detection[name]["categories"] = {}
        for category in CATEGORIES:
            events = [r for r in scored if r["anomaly"] == category]
            delays = []
            for run in episodes.get(category, []):
                hit = next((r for r in run if predictions(r)[name]), None)
                if hit:
                    delays.append(hit["timestamp"] - run[0]["timestamp"])
            detection[name]["categories"][category] = {"flagged": sum(predictions(r)[name] for r in events),
                "events": len(events), "episodes": len(episodes.get(category, [])), "episodes_detected": len(delays),
                "latency_s": summary(delays)}
    f = [r["fusion"] for r in rows if r["fusion"]]
    p = [r["physics"] for r in rows if "physics" in r["sources"]]
    both = [r for r in rows if len(r["sources"]) == 6 and r["fusion"]["fusion_mode"] == "combined"]
    duration = rows[-1]["timestamp"] - rows[0]["timestamp"]
    return {**meta, "aligned": len(aligned), "detector_cohort": len(scored), "excluded_by_detector": excluded,
        "detector_cohort_by_category": dict(Counter(r["anomaly"] for r in scored)),
        "deployed_alarm_flag_cohort": len(deployed_flag), "deployed_alarm_flag_comparison": flag_only,
        "missing_evidence": {"ml_warmup": sum(r["ml"]["model_ready"] is False for r in aligned),
                             "fusion_unknown": sum(r["fusion"]["integrity_status"] == "unknown" for r in aligned)},
        "excluded_from_direct_comparison":len(aligned)-len(scored),
        "vehicles": dict(Counter(r["vehicleId"] for r in aligned)),
        "anomaly_counts": dict(Counter(r["anomaly"] for r in aligned)),
        "event_time": [rows[0]["timestamp"], rows[-1]["timestamp"]], "observed_event_span_s": duration,
        "aligned_events_per_second": ratio(len(aligned),duration),
        "detection": detection, "localization": {"overall": localization(aligned),
            "categories": {k: localization([r for r in aligned if r["anomaly"] == k]) for k in CATEGORIES},
            "phases": {k: localization([r for r in aligned if phase(r)==k])
                       for k in ("startup","recovery","steady_state","unknown")}},
        "recovery": {**recovery, "completed_duration_s": summary(durations), "durations_s":durations,
            "reanchoring_error_m": summary(anchor_errors),
            "reanchor_events": recovery["completed"] + recovery["left_censored_reanchors"],
            "resolved_success_rate": ratio(recovery["completed"], recovery["completed"]+recovery["ended_without_reanchor"]),
            "stale":sum(r["estimate_stale"] is True for r in p), "provisional":sum(r["position_confidence"]=="provisional" for r in p),
            "physics_records":len(p)},
        "fusion": {"records":len(f),"modes":dict(Counter(r["fusion_mode"] for r in f)),
            "join_success_rate": ratio(sum(r["join_status"] == "matched" for r in f), len(f)),
            "withheld_rate": ratio(sum(r["selected_position"] is None for r in f), len(f)),
            "join_status":dict(Counter(r["join_status"] for r in f)),
            "withheld":sum(r["selected_position"] is None for r in f), "matched_join_ms":summary([r["join_wait_ms"] for r in f if r["join_status"]=="matched"]),
            "degraded_join_ms":summary([r["join_wait_ms"] for r in f if r["join_status"]!="matched"]),
            "combined_in_aligned":len(both),"end_to_end_latency":"Unmeasured: producer clock alignment and timestamp provenance not verified."}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path)
    args = parser.parse_args()
    dataset = ROOT / "dataset.json.gz"
    if args.capture:
        meta, rows = project(args.capture)
        dataset.write_bytes(gzip.compress(json.dumps({"metadata": meta, "rows": rows}, separators=(",", ":"), allow_nan=False).encode(), mtime=0))
    else:
        saved = json.loads(gzip.decompress(dataset.read_bytes()))
        meta, rows = saved["metadata"], saved["rows"]
    write_json(ROOT / "metrics.json", evaluate(meta, rows))
    replay = ROOT / "replay"
    replay.mkdir(exist_ok=True)
    start = rows[0]["timestamp"]
    # Fixed first ten minutes of the capture. Keep unmatched fusion events in sequence.
    replay_counts, replay_recovery, replay_vehicles = Counter(), Counter(), set()
    withheld, elapsed = 0, 0
    with (replay / "session.jsonl").open("w") as out:
        for r in rows:
            if r["timestamp"] >= start + 600:
                break
            if r["fusion"]:
                elapsed = r["timestamp"] - start
                withheld += r["fusion"]["selected_position"] is None
                replay_counts[r["anomaly"] or "unmatched"] += 1
                replay_recovery[r["physics"]["recovery_status"] or "unmatched"] += 1
                replay_vehicles.add(r["vehicleId"])
                out.write(json.dumps({"elapsed_s":r["timestamp"]-start,"fusion":r["fusion"],
                    "raw_gps":r["raw_gps"],"physics_position":r["physics"]["estimated_position"],
                    "ground_truth":r["truth"],"injected_anomaly":r["anomaly"]},separators=(",", ":"))+"\n")
    write_json(replay / "manifest.json", {"format_version":1,"start_event_epoch":start,
        "event_count": sum(replay_counts.values()), "duration_s": elapsed, "vehicles": sorted(replay_vehicles),
        "labels": dict(replay_counts), "withheld": withheld, "physics_recovery_states": dict(replay_recovery),
        "selection":"First ten event-time minutes, all captured fusion results, no filtering by outcome",
        "capture_started_at":meta["capture"]["started_at"],"source":"Deployed Condense pipeline; synthetic vehicle telemetry"})


if __name__ == "__main__":
    main()
