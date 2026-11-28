"""Causal, per-vehicle features derived exclusively from enriched observations."""

from collections import deque
from dataclasses import dataclass, field
import json
import math


FEATURE_VERSION = 2
FEATURES = (
    "interval_s", "wheel_speed_mps", "gps_displacement_m", "gps_speed_mps",
    "wheel_speed_error_mps", "heading_error_rad", "acceleration_error_mps2",
    "gps_acceleration_error_mps2", "yaw_error_radps", "gps_turn_error_rad",
    "step_residual_sigma", "short_residual_sigma", "rolling_residual_sigma",
    "rolling_speed_error_mps", "directional_persistence", "repeat_while_moving",
    "gps_unavailable", "gps_pair_missing", "motion_missing",
    "multiscale_residual_sigma", "coherent_drift_sigma", "lateral_residual_sigma", "low_motion_residual_sigma",
)
MAX_GAP_S = 35
WINDOW_S = 32
EARTH_RADIUS_M = 6_371_008.8


def angle(target, origin):
    return (target - origin + math.pi) % math.tau - math.pi


def finite_number(value, lower, upper):
    return float(value) if type(value) in (int, float) and lower <= value <= upper else None


def reject_constant(_value):
    raise ValueError("Non-JSON numeric constant")


@dataclass(frozen=True)
class Observation:
    event_id: str
    vehicle_id: str
    timestamp: int
    position: tuple[float, float] | None
    gps_status: str
    speed: float | None
    heading: float | None
    acceleration: float | None
    yaw: float | None

    @classmethod
    def decode(cls, value):
        try:
            return cls.from_payload(json.loads(value.decode("utf-8"), parse_constant=reject_constant))
        except (AttributeError, UnicodeError, ValueError, RecursionError):
            raise ValueError("Invalid enriched telemetry JSON or event identity") from None

    @classmethod
    def from_payload(cls, payload):
        if not isinstance(payload, dict):
            raise ValueError("Expected a telemetry object")
        event_id, vehicle_id, timestamp = (payload.get(key) for key in ("eventId", "vehicleId", "timestamp"))
        for key in (event_id, vehicle_id):
            if not isinstance(key, str) or not key.strip():
                raise ValueError("Missing eventId or vehicleId")
            key.encode("utf-8")
        if type(timestamp) is not int or not 0 < timestamp <= 253402300799:
            raise ValueError("Invalid timestamp")
        gps = payload.get("gps")
        gps = gps if isinstance(gps, dict) else {}
        lat = finite_number(gps.get("lat"), -90, 90)
        lon = finite_number(gps.get("lon"), -180, 180)
        position = None
        if gps.get("available") is True and lat is not None and lon is not None:
            position, status = (lat, lon), "available"
        elif gps.get("available") is False and gps.get("lat") is None and gps.get("lon") is None:
            status = "unavailable"
        else:
            status = "invalid"
        motion = payload.get("motion")
        motion = motion if isinstance(motion, dict) else {}
        heading = finite_number(motion.get("heading_deg"), 0, 360)
        return cls(
            event_id, vehicle_id, timestamp, position, status, finite_number(motion.get("speed_mps"), 0, 100),
            math.radians(heading) if heading is not None and heading < 360 else None,
            finite_number(motion.get("acceleration_mps2"), -15, 15),
            finite_number(motion.get("yaw_rate_radps"), -3, 3),
        )


def gps_vector(before, after):
    lat1, lon1 = map(math.radians, before)
    lat2, lon2 = map(math.radians, after)
    dlon = angle(lon2, lon1)
    h = math.sin((lat2 - lat1) / 2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2)**2
    distance = 2 * EARTH_RADIUS_M * math.asin(math.sqrt(min(1, max(0, h))))
    bearing = math.atan2(
        math.sin(dlon) * math.cos(lat2),
        math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(dlon),
    )
    return distance, bearing


@dataclass(frozen=True)
class Link:
    start: int
    end: int
    east_error: float
    north_error: float
    path_error: float
    motion_variance: float
    gps_speed: float
    gps_bearing: float
    wheel_bearing: float
    has_course: bool
    wheel_path: float


@dataclass
class History:
    last: Observation | None = None
    steps: int = 0
    links: deque = field(default_factory=deque)
    repeat_m: float = 0.0


@dataclass(frozen=True)
class Features:
    values: tuple | None
    reasons: tuple[str, ...]
    gps_unavailable: bool


def rolling(links):
    if not links:
        return None, None, None
    net = math.hypot(sum(link.east_error for link in links), sum(link.north_error for link in links))
    total = sum(math.hypot(link.east_error, link.north_error) for link in links)
    # Consecutive GPS differences cancel shared endpoint error in the accumulated vector.
    sigma = math.sqrt(18 + sum(link.motion_variance for link in links))
    return net / sigma, abs(sum(link.path_error for link in links)) / (links[-1].end - links[0].start), net / max(total, 1e-9)


def drift_evidence(links):
    """Compare multiple recent displacement baselines and corroborate drift direction."""
    if not links:
        return None, None, None, None
    prefixes = [(0.0, 0.0, 0.0, 0.0)]
    for link in links:
        east, north, variance, path = prefixes[-1]
        prefixes.append((east + link.east_error, north + link.north_error,
                         variance + link.motion_variance, path + link.wheel_path))
    total_east, total_north, total_variance, total_path = prefixes[-1]
    best = coherent = lateral = low_motion = 0.0
    for index, ((east, north, variance, path), link) in enumerate(zip(prefixes, links)):
        duration = links[-1].end - link.start
        if duration < 3:
            continue
        east_delta, north_delta = total_east - east, total_north - north
        sigma = math.sqrt(18 + total_variance - variance)
        magnitude = math.hypot(east_delta, north_delta) / sigma
        best = max(best, magnitude)
        if total_path - path <= 0.8 * duration:
            low_motion = max(low_motion, magnitude)
        if abs(angle(links[-1].wheel_bearing, link.wheel_bearing)) < 0.4:
            across = east_delta * math.cos(link.wheel_bearing) - north_delta * math.sin(link.wheel_bearing)
            lateral = max(lateral, abs(across) / sigma)
        for mid in range(index + 1, len(links)):
            mid_east, mid_north, mid_variance, _ = prefixes[mid]
            ax, ay = mid_east - east, mid_north - north
            bx, by = total_east - mid_east, total_north - mid_north
            an, bn = math.hypot(ax, ay), math.hypot(bx, by)
            if an and bn:
                alignment = max(0.0, (ax * bx + ay * by) / (an * bn))
                coherent = max(coherent, alignment * min(
                    an / math.sqrt(18 + mid_variance - variance), bn / math.sqrt(18 + total_variance - mid_variance)
                ))
    return best, coherent, lateral, low_motion


class FeatureExtractor:
    def __init__(self):
        self.vehicles = {}

    def process(self, current):
        history = self.vehicles.setdefault(current.vehicle_id, History())
        previous = history.last
        if previous and (current.timestamp <= previous.timestamp or current.event_id == previous.event_id):
            return None
        history.last = current
        reasons = []
        if current.gps_status != "available":
            reasons.append("gps_unavailable" if current.gps_status == "unavailable" else "invalid_gps")
        missing_motion = any(value is None for value in (current.speed, current.heading, current.acceleration, current.yaw))
        if missing_motion:
            reasons.append("missing_motion")
        unavailable = current.gps_status == "unavailable"
        seconds = current.timestamp - previous.timestamp if previous else 0
        if not seconds or seconds > MAX_GAP_S:
            history.steps, history.repeat_m = 0, 0.0
            history.links.clear()
            if seconds:
                reasons.append("sampling_gap")
            return Features(None, (*reasons, "warmup"), unavailable)
        history.steps = min(2, history.steps + 1)

        values = {key: None for key in FEATURES}
        values.update(interval_s=seconds, wheel_speed_mps=current.speed, gps_unavailable=float(unavailable),
                      gps_pair_missing=float(previous.position is None or current.position is None),
                      motion_missing=float(missing_motion), repeat_while_moving=0.0)
        wheel_known = previous.speed is not None and current.speed is not None
        if wheel_known and current.acceleration is not None:
            values["acceleration_error_mps2"] = abs((current.speed - previous.speed) / seconds - current.acceleration)
        if current.heading is not None and previous.heading is not None and current.yaw is not None:
            values["yaw_error_radps"] = abs(angle(current.heading, previous.heading) / seconds - current.yaw)

        if previous.position is None or current.position is None:
            history.links.clear()
            history.repeat_m = 0.0
        else:
            distance, bearing = gps_vector(previous.position, current.position)
            values.update(gps_displacement_m=distance, gps_speed_mps=distance / seconds)
            if wheel_known:
                mean_speed = (previous.speed + current.speed) / 2
                values["wheel_speed_error_mps"] = abs(distance / seconds - mean_speed)
                history.repeat_m = history.repeat_m + mean_speed * seconds if distance < 0.25 else 0.0
                values["repeat_while_moving"] = max(0.0, history.repeat_m - 3)
            else:
                history.repeat_m = 0.0
            if wheel_known and previous.heading is not None and current.heading is not None:
                self.append_link(history, previous, current, seconds, mean_speed, distance, bearing, values)
            else:
                history.links.clear()

        while history.links and current.timestamp - history.links[0].start > WINDOW_S:
            history.links.popleft()
        recent = list(history.links)
        short = [link for link in recent if current.timestamp - link.start <= 14]
        values["short_residual_sigma"], _, _ = rolling(short)
        values["rolling_residual_sigma"], values["rolling_speed_error_mps"], values["directional_persistence"] = rolling(recent)
        (values["multiscale_residual_sigma"], values["coherent_drift_sigma"],
         values["lateral_residual_sigma"], values["low_motion_residual_sigma"]) = drift_evidence(recent)
        if history.steps < 2:
            return Features(None, (*reasons, "warmup"), unavailable)
        if current.position is None and current.speed is None and current.yaw is None and not unavailable:
            return Features(None, (*reasons, "insufficient_measurements"), unavailable)
        return Features(tuple(values[key] for key in FEATURES), tuple(reasons), unavailable)

    @staticmethod
    def append_link(history, previous, current, seconds, mean_speed, distance, bearing, values):
        turn = angle(current.heading, previous.heading)
        if current.yaw is not None:
            # Endpoint yaw is informative for short steps. Heading endpoints dominate sparse steps.
            turn = angle(turn + 0.15 / seconds * angle(current.yaw * seconds, turn), 0)
        half = turn / 2
        wheel_bearing = previous.heading + half
        path = mean_speed * seconds
        if previous.acceleration is not None and current.acceleration is not None:
            # A bounded Hermite correction accounts for changing speed between wheel endpoints.
            correction = (previous.acceleration - current.acceleration) * seconds**2 / 12
            path += max(-0.25 * path, min(0.25 * path, correction))
        chord = path * (math.sin(half) / half if half else 1)
        east = distance * math.sin(bearing) - chord * math.sin(wheel_bearing)
        north = distance * math.cos(bearing) - chord * math.cos(wheel_bearing)
        variance = (0.35 * seconds)**2 + (0.05 * path)**2 + (0.18 * seconds * (seconds - 1))**2
        values["step_residual_sigma"] = math.hypot(east, north) / math.sqrt(18 + variance)
        has_course = min(distance, chord) >= 10
        if has_course:
            values["heading_error_rad"] = abs(angle(bearing, wheel_bearing))
        if history.links:
            last = history.links[-1]
            if current.acceleration is not None and previous.acceleration is not None:
                midpoint_s = (seconds + last.end - last.start) / 2
                values["gps_acceleration_error_mps2"] = abs(
                    (distance / seconds - last.gps_speed) / midpoint_s - (current.acceleration + previous.acceleration) / 2
                )
            if has_course and last.has_course:
                values["gps_turn_error_rad"] = abs(angle(angle(bearing, last.gps_bearing), angle(wheel_bearing, last.wheel_bearing)))
        history.links.append(Link(previous.timestamp, current.timestamp, east, north, distance - chord, variance,
                                  distance / seconds, bearing, wheel_bearing, has_course, path))
