"""Collect and analyze an isolated sample with python -m scripts.analyze_telemetry."""

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
import json
import logging
import math
from pathlib import Path
import signal
import sqlite3
import statistics
from tempfile import TemporaryDirectory
from time import monotonic

from confluent_kafka import KafkaException

from services.collector import main as collector


ANALYSIS_GROUP = "r3ge_analysis"
TOPIC = "r3ge_vehicle_telematics"
EARTH_RADIUS_KM = 6371.0088
ROAD_SPEED_LIMIT_KMH = 300
SPEED_TO_KMH = {"km/h": 1, "mph": 1.609344, "m/s": 3.6, "knots": 1.852}
LOGGER = logging.getLogger(__name__)
MISSING = object()


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


def bounded(value, low, high=math.inf):
    return number(value) and low <= value <= high


FIELD_CHECKS = {
    "vehicleId": lambda value: isinstance(value, str) and bool(value.strip()),
    "timestamp": lambda value: type(value) is int and 0 < value <= 253402300799,
    "location": lambda value: isinstance(value, dict),
    "location.lat": lambda value: bounded(value, -90, 90),
    "location.lon": lambda value: bounded(value, -180, 180),
    "speed": lambda value: bounded(value, 0),
    "rpm": lambda value: type(value) is int and value >= 0,
    "fuelLevel": lambda value: bounded(value, 0, 100),
    "engineTemp": number,
    "tirePressure": lambda value: isinstance(value, dict),
    "tirePressure.frontLeft": lambda value: bounded(value, 0),
    "tirePressure.frontRight": lambda value: bounded(value, 0),
    "tirePressure.rearLeft": lambda value: bounded(value, 0),
    "tirePressure.rearRight": lambda value: bounded(value, 0),
    "ignition": lambda value: isinstance(value, str) and value.lower() in {"on", "off"},
}


class SampleStop:
    """Give the existing collector a row limit and a wall-clock deadline."""

    def __init__(self, database, limit, timeout):
        self.database = database
        self.limit = limit
        self.deadline = monotonic() + timeout
        self.interrupted = False

    def is_set(self):
        return (
            self.interrupted
            or monotonic() >= self.deadline
            or self.database.execute("SELECT count(*) FROM telemetry").fetchone()[0] >= self.limit
        )


def collect_sample(limit, timeout):
    config, _ = collector.load_kafka_config()
    config.update({
        "group.id": ANALYSIS_GROUP,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": collector.required_setting("KAFKA_USERNAME"),
        "sasl.password": collector.required_setting("KAFKA_PASSWORD"),
        "log_level": 0,
    })
    config.pop("ssl.ca.location", None)

    with TemporaryDirectory(prefix="telemetry-analysis-") as directory:
        path = Path(directory) / "sample.db"
        with closing(sqlite3.connect(path)) as database:
            stop = SampleStop(database, limit, timeout)
            handlers = {}

            def interrupt(_signum, _frame):
                stop.interrupted = True

            try:
                for signum in (signal.SIGINT, signal.SIGTERM):
                    handlers[signum] = signal.signal(signum, interrupt)
                collector.run_collector(config, TOPIC, path, stop)
            except KafkaException as error:
                LOGGER.error("Kafka sampling stopped (%s)", error.args[0].name())
                if not database.execute("SELECT count(*) FROM telemetry").fetchone()[0]:
                    raise
            finally:
                for signum, handler in handlers.items():
                    signal.signal(signum, handler)

            return [
                (partition, offset, json.loads(payload))
                for partition, offset, payload in database.execute(
                    "SELECT kafka_partition, kafka_offset, payload FROM telemetry ORDER BY rowid"
                )
            ]


def get_field(payload, field):
    parent, separator, key = field.partition(".")
    value = payload.get(parent, MISSING)
    if separator:
        return value.get(key, MISSING) if isinstance(value, dict) else MISSING
    return value


def summarize(values):
    if not values:
        return {"n": 0}
    return {
        "n": len(values),
        "min": round(min(values), 3),
        "median": round(statistics.median(values), 3),
        "p95": round(statistics.quantiles(values, n=20, method="inclusive")[-1], 3)
        if len(values) > 1 else round(values[0], 3),
        "max": round(max(values), 3),
    }


def correlation(left, right):
    try:
        return round(statistics.correlation(left, right), 4)
    except statistics.StatisticsError:
        return None


def haversine_km(start, end):
    lat1, lon1 = map(math.radians, start)
    lat2, lon2 = map(math.radians, end)
    haversine = math.sin((lat2 - lat1) / 2) ** 2
    haversine += math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(min(1, max(0, haversine))))


def speed_comparisons(segments):
    comparable = [
        (segment["gps_kmh"], statistics.mean(segment["reported_speed"]))
        for segment in segments
        if segment["gps_kmh"] is not None and None not in segment["reported_speed"]
    ]
    comparisons = {}
    for unit, factor in SPEED_TO_KMH.items():
        observed = [gps for gps, _ in comparable]
        reported = [raw * factor for _, raw in comparable]
        errors = [abs(gps - speed) for gps, speed in zip(observed, reported)]
        comparisons[unit] = {
            "n": len(errors),
            "median_abs_error_kmh": round(statistics.median(errors), 3) if errors else None,
            "within_5_kmh_or_25_percent": sum(
                error <= max(5, speed * 0.25) for error, speed in zip(errors, reported)
            ),
            "gps_to_reported_ratio": summarize(
                [gps / speed for gps, speed in zip(observed, reported) if speed > 0]
            ),
            "pearson_r": correlation(observed, reported),
        }
    return comparisons


def ignition_analysis(points):
    complete = [
        (point["speed"], point["rpm"], point["ignition"].lower())
        for point in points
        if all(point[field] is not None for field in ("speed", "rpm", "ignition"))
    ]
    speed = [row[0] for row in complete]
    rpm = [row[1] for row in complete]
    on = [state == "on" for _, _, state in complete]
    result = {
        "n_complete": len(complete),
        "speed_rpm_pearson_r": correlation(speed, rpm),
        "ignition_on_speed_pearson_r": correlation(on, speed),
        "ignition_on_rpm_pearson_r": correlation(on, rpm),
    }
    for state in ("on", "off"):
        state_rows = [(speed, rpm) for speed, rpm, ignition in complete if ignition == state]
        speeds = [speed for speed, _ in state_rows]
        rpms = [rpm for _, rpm in state_rows]
        result[state] = {
            "n": len(state_rows),
            "nonzero_speed": sum(speed > 0 for speed in speeds),
            "nonzero_rpm": sum(rpm > 0 for rpm in rpms),
            "median_speed_raw": statistics.median(speeds) if speeds else None,
            "median_rpm": statistics.median(rpms) if rpms else None,
            "speed_rpm_pearson_r": correlation(speeds, rpms),
        }
    return result


def analyze(records):
    quality = {field: Counter(missing=0, invalid=0) for field in FIELD_CHECKS}
    points = []
    vehicles = defaultdict(list)
    for partition, offset, payload in records:
        point = {"partition": partition, "offset": offset}
        for field, check in FIELD_CHECKS.items():
            value = get_field(payload, field)
            if value is MISSING or value is None:
                quality[field]["missing"] += 1
                value = None
            elif not check(value):
                quality[field]["invalid"] += 1
                value = None
            point[field] = value
        points.append(point)
        if point["vehicleId"] is not None:
            vehicles[point["vehicleId"]].append(point)

    per_vehicle = {}
    all_intervals = []
    segments = []
    previous_by_partition = {}
    timestamp_regressions = 0
    for vehicle, readings in sorted(vehicles.items()):
        timed = [point for point in readings if point["timestamp"] is not None]
        for point in timed:
            key = (vehicle, point["partition"])
            previous = previous_by_partition.get(key, point["timestamp"])
            timestamp_regressions += point["timestamp"] < previous
            previous_by_partition[key] = point["timestamp"]
        timed.sort(key=lambda point: point["timestamp"])
        intervals = []
        for left, right in zip(timed, timed[1:]):
            seconds = right["timestamp"] - left["timestamp"]
            intervals.append(seconds)
            start = (left["location.lat"], left["location.lon"])
            end = (right["location.lat"], right["location.lon"])
            if None in (*start, *end):
                continue
            distance = haversine_km(start, end)
            segments.append({
                "vehicle": vehicle,
                "from_timestamp": left["timestamp"],
                "to_timestamp": right["timestamp"],
                "from_coordinates": start,
                "to_coordinates": end,
                "seconds": seconds,
                "km": distance,
                "gps_kmh": distance * 3600 / seconds if seconds else None,
                "reported_speed": [left["speed"], right["speed"]],
                "rpm": [left["rpm"], right["rpm"]],
                "ignition": [left["ignition"], right["ignition"]],
            })
        per_vehicle[vehicle] = {"messages": len(readings), "interval_s": summarize(intervals)}
        all_intervals.extend(intervals)

    gps_speeds = [segment["gps_kmh"] for segment in segments if segment["gps_kmh"] is not None]
    distances = [segment["km"] for segment in segments]
    by_distance = sorted(segments, key=lambda segment: segment["km"])
    representative = sorted({0, len(by_distance) // 2, max(0, len(by_distance) - 2), len(by_distance) - 1})
    epoch = sorted(point["timestamp"] for point in points if point["timestamp"] is not None)
    kafka_positions = defaultdict(list)
    for partition, offset, _ in records:
        kafka_positions[partition].append(offset)

    return {
        "messages": len(points),
        "unique_vehicles": len(vehicles),
        "partitions": {
            partition: {"n": len(offsets), "min_offset": min(offsets), "max_offset": max(offsets)}
            for partition, offsets in sorted(kafka_positions.items())
        },
        "timestamp_range_utc": [
            datetime.fromtimestamp(timestamp, timezone.utc).isoformat()
            for timestamp in (epoch[0], epoch[-1])
        ] if epoch else [],
        "sampling_intervals_s": summarize(all_intervals),
        "same_timestamp_intervals": all_intervals.count(0),
        "timestamp_regressions_within_partition": timestamp_regressions,
        "per_vehicle": per_vehicle,
        "gps_displacement_km": summarize(distances),
        "gps_calculated_speed_kmh": summarize(gps_speeds),
        "movement_flags": {
            "over_300_kmh": sum(speed > ROAD_SPEED_LIMIT_KMH for speed in gps_speeds),
            "over_1000_kmh": sum(speed > 1000 for speed in gps_speeds),
            "at_least_1_km_within_10_s": sum(
                segment["km"] >= 1 and segment["seconds"] <= 10 for segment in segments
            ),
            "same_timestamp_over_100_m": sum(
                segment["seconds"] == 0 and segment["km"] > 0.1 for segment in segments
            ),
        },
        "speed_unit_comparisons": speed_comparisons(segments),
        "ignition": ignition_analysis(points),
        "field_quality": quality,
        "representative_segments": [by_distance[index] for index in representative] if segments else [],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=300, help="maximum number of collected messages")
    parser.add_argument("--timeout", type=float, default=120, help="collection deadline in seconds")
    args = parser.parse_args()
    if args.limit < 1 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--limit and --timeout must be positive")
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
    try:
        records = collect_sample(args.limit, args.timeout)
    except KafkaException:
        return 1
    except (OSError, sqlite3.Error, ValueError) as error:
        LOGGER.error("Analysis stopped: %s", error)
        return 1
    if not records:
        LOGGER.error("No telemetry received before collection ended")
        return 1
    if len(records) < args.limit:
        LOGGER.warning("Analyzing a partial sample of %d/%d messages", len(records), args.limit)
    print(json.dumps(analyze(records), indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
