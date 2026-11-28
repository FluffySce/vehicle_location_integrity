"""Environment settings for the enrichment service."""

from dataclasses import dataclass, field
import json
import math
import os
from pathlib import Path

from dotenv import load_dotenv


ANOMALY_TYPES = ("spoof", "drift", "dropout", "freeze", "excessive_noise")


@dataclass(frozen=True)
class SensorNoise:
    gps_m: float = 3.0
    speed_mps: float = 0.2
    heading_deg: float = 2.0
    acceleration_mps2: float = 0.12
    yaw_rate_radps: float = 0.015


@dataclass(frozen=True)
class AnomalySettings:
    probability: float
    duration_s: int
    severity_m: float | None = None


def default_anomalies():
    return {
        "spoof": AnomalySettings(0.02, 12, 150),
        "drift": AnomalySettings(0.02, 25, 80),
        "dropout": AnomalySettings(0.02, 15),
        "freeze": AnomalySettings(0.02, 15),
        "excessive_noise": AnomalySettings(0.02, 18, 35),
    }


@dataclass(frozen=True)
class SimulationSettings:
    seed: int = 42
    starts: tuple = ((12.9716, 77.5946), (12.9352, 77.6245), (13.0358, 77.597))
    max_speed_mps: float = 30.0
    max_acceleration_mps2: float = 2.5
    max_braking_mps2: float = 4.0
    max_yaw_rate_radps: float = 0.25
    max_lateral_acceleration_mps2: float = 2.5
    max_gap_s: int = 120
    anomaly_cooldown_s: int = 15
    noise: SensorNoise = field(default_factory=SensorNoise)
    anomalies: dict = field(default_factory=default_anomalies)


@dataclass(frozen=True)
class KafkaSettings:
    connection: dict
    input_topic: str
    enriched_topic: str
    truth_topic: str
    group: str
    max_event_age_s: int
    max_future_s: int


def env_required(name):
    if not (value := os.environ.get(name)):
        raise ValueError(f"Missing setting {name}")
    return value


def env_int(name, default, minimum=0):
    try:
        value = int(os.environ.get(name) or default)
    except ValueError:
        raise ValueError(f"{name} must be an integer") from None
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return value


def env_json(name, default):
    if not (raw := os.environ.get(name)):
        return default
    try:
        return json.loads(raw)
    except (ValueError, RecursionError):
        raise ValueError(f"{name} must contain valid JSON") from None


def in_range(value, minimum, maximum):
    return type(value) in (int, float) and minimum <= value <= maximum


def starting_positions(defaults):
    name = "ENRICHMENT_START_POSITIONS"
    positions = env_json(name, defaults)
    if not isinstance(positions, (list, tuple)) or not positions or any(
        not isinstance(point, (list, tuple)) or len(point) != 2
        or not in_range(point[0], -90, 90) or not in_range(point[1], -180, 180)
        for point in positions
    ):
        raise ValueError(f"{name} must contain at least one [latitude, longitude] pair")
    return tuple(tuple(point) for point in positions)


def sensor_noise():
    name = "ENRICHMENT_SENSOR_NOISE"
    overrides = env_json(name, {})
    if not isinstance(overrides, dict) or any(
        key not in SensorNoise.__dataclass_fields__ or not in_range(value, 0, 1_000_000)
        for key, value in overrides.items()
    ):
        raise ValueError(f"{name} must map known sensor names to finite nonnegative deviations")
    return SensorNoise(**overrides)


def anomaly_settings(defaults):
    name = "ENRICHMENT_ANOMALIES"
    settings = env_json(name, None)
    if settings is None:
        return defaults
    if not isinstance(settings, dict) or set(settings) - set(ANOMALY_TYPES):
        raise ValueError(f"{name} must map known anomaly types to settings")
    result = {}
    for kind, spec in settings.items():
        needs_meters = kind in {"spoof", "drift", "excessive_noise"}
        keys = {"probability", "duration_s", "severity_m"} if needs_meters else {"probability", "duration_s"}
        if (
            not isinstance(spec, dict) or set(spec) != keys
            or not in_range(spec["probability"], 0, 1)
            or type(spec["duration_s"]) is not int or spec["duration_s"] <= 0
            or (needs_meters and not in_range(spec["severity_m"], 0, 1_000_000))
        ):
            raise ValueError(f"Invalid settings for {name}.{kind}")
        result[kind] = AnomalySettings(**spec)
    if math.fsum(spec.probability for spec in result.values()) > 1:
        raise ValueError(f"{name} probabilities must sum to at most 1")
    return result


def load_settings():
    load_dotenv(Path(__file__).resolve().parents[2] / ".env")
    protocol = (os.environ.get("KAFKA_SECURITY_PROTOCOL") or "SASL_PLAINTEXT").upper()
    if protocol not in {"SASL_PLAINTEXT", "SASL_SSL"}:
        raise ValueError("KAFKA_SECURITY_PROTOCOL must be SASL_PLAINTEXT or SASL_SSL")
    connection = {
        "bootstrap.servers": env_required("KAFKA_BOOTSTRAP_SERVERS"),
        "security.protocol": protocol,
        "sasl.mechanism": os.environ.get("KAFKA_SASL_MECHANISM") or "SCRAM-SHA-512",
        "sasl.username": env_required("KAFKA_USERNAME"),
        "sasl.password": env_required("KAFKA_PASSWORD"),
    }
    if protocol == "SASL_SSL" and (ca_location := os.environ.get("KAFKA_SSL_CA_LOCATION")):
        connection["ssl.ca.location"] = ca_location

    topics = (
        os.environ.get("KAFKA_RAW_TOPIC") or "r3ge_vehicle_telematics",
        os.environ.get("KAFKA_ENRICHED_TOPIC") or "r3ge_enriched_telemetry",
        os.environ.get("KAFKA_GROUND_TRUTH_TOPIC") or "r3ge_ground_truth",
    )
    if len(set(topics)) != len(topics):
        raise ValueError("Input, enriched, and ground-truth topics must be distinct")
    kafka = KafkaSettings(
        connection, *topics,
        group=os.environ.get("KAFKA_ENRICHMENT_GROUP") or "r3ge_enrichment",
        max_event_age_s=env_int("ENRICHMENT_MAX_EVENT_AGE_S", 0),
        max_future_s=env_int("ENRICHMENT_MAX_FUTURE_S", 300),
    )
    defaults = SimulationSettings()
    simulation = SimulationSettings(
        seed=env_int("ENRICHMENT_SEED", defaults.seed),
        starts=starting_positions(defaults.starts),
        max_gap_s=env_int("ENRICHMENT_MAX_GAP_S", defaults.max_gap_s, minimum=1),
        anomaly_cooldown_s=env_int("ENRICHMENT_ANOMALY_COOLDOWN_S", defaults.anomaly_cooldown_s),
        noise=sensor_noise(),
        anomalies=anomaly_settings(defaults.anomalies),
    )
    return kafka, simulation
