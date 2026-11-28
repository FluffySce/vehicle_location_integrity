"""Seeded vehicle kinematics, sensor observations, and GPS-only faults."""

from dataclasses import dataclass
import hashlib
import math
import random

from services.enrichment.config import ANOMALY_TYPES


EARTH_RADIUS_M = 6_371_008.8


def clamp(value, lower, upper):
    return max(lower, min(value, upper))


def destination(lat, lon, bearing, distance_m):
    """Move along a great-circle bearing with a distance in meters."""
    if distance_m == 0:
        return lat, lon
    lat, lon = math.radians(lat), math.radians(lon)
    arc = distance_m / EARTH_RADIUS_M
    new_lat = math.asin(clamp(
        math.sin(lat) * math.cos(arc) + math.cos(lat) * math.sin(arc) * math.cos(bearing),
        -1, 1,
    ))
    new_lon = lon + math.atan2(
        math.sin(bearing) * math.sin(arc) * math.cos(lat),
        math.cos(arc) - math.sin(lat) * math.sin(new_lat),
    )
    return math.degrees(new_lat), (math.degrees(new_lon) + 180) % 360 - 180


def distance_m(start, end):
    lat1, lon1 = map(math.radians, start)
    lat2, lon2 = map(math.radians, end)
    value = math.sin((lat2 - lat1) / 2) ** 2
    value += math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(clamp(value, 0, 1)))


@dataclass
class Scenario:
    kind: str
    start: int
    end: int
    severity_m: float | None
    bearing_rad: float


@dataclass
class Vehicle:
    timestamp: int
    lat: float
    lon: float
    heading_rad: float
    driving_rng: random.Random
    scenario_rng: random.Random
    speed_mps: float = 0
    acceleration_mps2: float = 0
    yaw_rate_radps: float = 0
    target_speed_mps: float = 0
    target_yaw_radps: float = 0
    command_remaining_s: int = 0
    scenario: Scenario | None = None
    last_healthy_gps: tuple[float, float] | None = None
    next_anomaly_at: int = 0


class Simulator:
    def __init__(self, settings):
        self.settings = settings
        self.vehicles = {}

    def rng(self, vehicle_id, purpose):
        material = f"{self.settings.seed}:{purpose}:{vehicle_id}".encode("utf-8")
        return random.Random(hashlib.sha256(material).digest())

    def new_vehicle(self, vehicle_id, timestamp):
        driving_rng = self.rng(vehicle_id, "driving")
        lat, lon = driving_rng.choice(self.settings.starts)
        return Vehicle(
            timestamp, lat, lon, driving_rng.random() * math.tau,
            driving_rng, self.rng(vehicle_id, "scenarios"),
        )

    def step(self, vehicle, target_speed, target_yaw):
        """Integrate one second with bounded velocity change and midpoint bearing."""
        settings = self.settings
        speed = vehicle.speed_mps
        acceleration = clamp(
            target_speed - speed, -settings.max_braking_mps2, settings.max_acceleration_mps2
        )
        next_speed = clamp(speed + acceleration, 0, settings.max_speed_mps)
        peak_speed = max(speed, next_speed)
        yaw = 0.0
        if peak_speed:
            limit = min(settings.max_yaw_rate_radps, settings.max_lateral_acceleration_mps2 / peak_speed)
            yaw = clamp(target_yaw, -limit, limit)
        vehicle.lat, vehicle.lon = destination(
            vehicle.lat, vehicle.lon, vehicle.heading_rad + yaw / 2, (speed + next_speed) / 2
        )
        vehicle.heading_rad = (vehicle.heading_rad + yaw) % math.tau
        vehicle.speed_mps = next_speed
        vehicle.acceleration_mps2 = next_speed - speed
        vehicle.yaw_rate_radps = yaw

    def advance(self, vehicle, timestamp):
        elapsed = timestamp - vehicle.timestamp
        settings = self.settings
        active_seconds = min(elapsed, settings.max_gap_s)
        for _ in range(active_seconds):
            if vehicle.command_remaining_s == 0:
                rng = vehicle.driving_rng
                vehicle.command_remaining_s = rng.randint(5, 22)
                vehicle.target_speed_mps = (
                    0.0 if rng.random() < 0.22 else rng.uniform(0.25, 1) * settings.max_speed_mps
                )
                vehicle.target_yaw_radps = rng.uniform(-0.18, 0.18) if rng.random() < 0.35 else 0.0
            self.step(vehicle, vehicle.target_speed_mps, vehicle.target_yaw_radps)
            vehicle.command_remaining_s -= 1

        remaining = elapsed - active_seconds
        if remaining:
            # Bound work on a long gap by braking to a stop and leaving the vehicle parked.
            braking_seconds = min(remaining, math.ceil(vehicle.speed_mps / settings.max_braking_mps2))
            for _ in range(braking_seconds):
                self.step(vehicle, 0, 0)
            if braking_seconds < remaining:
                vehicle.acceleration_mps2 = 0.0
                vehicle.yaw_rate_radps = 0.0
            vehicle.command_remaining_s = 0
        vehicle.timestamp = timestamp

    def active_scenario(self, vehicle):
        timestamp = vehicle.timestamp
        if (scenario := vehicle.scenario) is not None:
            if timestamp < scenario.end:
                return scenario
            vehicle.scenario = None
            vehicle.next_anomaly_at = timestamp + self.settings.anomaly_cooldown_s
            return None

        if vehicle.last_healthy_gps is None or timestamp < vehicle.next_anomaly_at:
            return None
        roll = vehicle.scenario_rng.random()
        for kind in ANOMALY_TYPES:
            if (spec := self.settings.anomalies.get(kind)) is None:
                continue
            if roll < spec.probability:
                vehicle.scenario = Scenario(
                    kind, timestamp, timestamp + spec.duration_s, spec.severity_m,
                    vehicle.scenario_rng.random() * math.tau,
                )
                return vehicle.scenario
            roll -= spec.probability
        return None

    def gps_observation(self, vehicle_id, vehicle):
        coordinates = vehicle.lat, vehicle.lon
        rng = self.rng(vehicle_id, f"gps:{vehicle.timestamp}")
        noise = self.settings.noise.gps_m
        north, east = rng.gauss(0, noise), rng.gauss(0, noise)
        clean = destination(*coordinates, math.atan2(east, north), math.hypot(east, north))
        scenario = self.active_scenario(vehicle)
        severity = 0.0
        if scenario is None:
            vehicle.last_healthy_gps = clean
            observed = clean
            kind = "normal"
        else:
            kind, severity = scenario.kind, scenario.severity_m
            if kind == "dropout":
                observed = (None, None)
            elif kind == "freeze":
                observed = vehicle.last_healthy_gps
                severity = distance_m(coordinates, observed)
            elif kind == "excessive_noise":
                north, east = rng.gauss(0, severity), rng.gauss(0, severity)
                observed = destination(*clean, math.atan2(east, north), math.hypot(east, north))
            else:
                if kind == "drift":
                    fraction = (vehicle.timestamp - scenario.start) / (scenario.end - scenario.start)
                    severity *= fraction
                observed = destination(*clean, scenario.bearing_rad, severity)
        return (
            {"lat": observed[0], "lon": observed[1], "available": kind != "dropout"},
            {"type": kind, "active": scenario is not None, "severity_m": severity},
        )

    def process(self, identity):
        vehicle_id, timestamp = identity["vehicleId"], identity["timestamp"]
        vehicle = self.vehicles.get(vehicle_id)
        if vehicle is None:
            vehicle = self.vehicles[vehicle_id] = self.new_vehicle(vehicle_id, timestamp)
        elif timestamp <= vehicle.timestamp:
            return None
        else:
            self.advance(vehicle, timestamp)

        heading = math.degrees(vehicle.heading_rad) % 360
        gps, anomaly = self.gps_observation(vehicle_id, vehicle)
        noise = self.settings.noise
        rng = self.rng(vehicle_id, f"motion-sensors:{timestamp}")
        enriched = {
            **identity,
            "gps": gps,
            "motion": {
                "speed_mps": max(0.0, vehicle.speed_mps + rng.gauss(0, noise.speed_mps)),
                "heading_deg": (heading + rng.gauss(0, noise.heading_deg)) % 360,
                "acceleration_mps2": vehicle.acceleration_mps2 + rng.gauss(0, noise.acceleration_mps2),
                "yaw_rate_radps": vehicle.yaw_rate_radps + rng.gauss(0, noise.yaw_rate_radps),
            },
        }
        truth = {
            **identity,
            "position": {"lat": vehicle.lat, "lon": vehicle.lon},
            "speed_mps": vehicle.speed_mps,
            "heading_deg": heading,
            "acceleration_mps2": vehicle.acceleration_mps2,
            "yaw_rate_radps": vehicle.yaw_rate_radps,
            "anomaly": anomaly,
        }
        return enriched, truth
