"""Runtime configuration for the localization transform."""

from dataclasses import dataclass, fields
import json
import os
from pathlib import Path

from dotenv import load_dotenv


@dataclass(frozen=True)
class FilterSettings:
    gps_sigma_m: float = 3.0
    initial_sigma_m: float = 10.0
    process_sigma_m_per_sqrt_s: float = 0.8
    wheel_sigma_mps: float = 0.35
    heading_sigma_deg: float = 3.0
    interpolation_sigma_mps2: float = 0.25
    missing_motion_sigma_mps: float = 1.5
    gap_sigma_mps: float = 3.0
    max_gap_s: int = 20
    max_prediction_s: int = 35
    max_speed_mps: float = 55.0
    stationary_speed_mps: float = 0.35
    innovation_limit: float = 4.0
    max_residual_m: float = 35.0
    wheel_disagreement_mps: float = 4.0
    freeze_tolerance_m: float = 0.25
    freeze_travel_m: float = 4.0
    drift_window_s: int = 25
    drift_limit_m: float = 22.0
    reacquire_after_s: int = 12
    reacquire_fixes: int = 3
    reacquire_max_residual_m: float = 90.0
    stale_after_s: int = 30
    recovery_uncertainty_m: float = 100.0
    recovery_rejections: int = 3
    recovery_max_link_s: int = 15
    recovery_duration_s: int = 8
    recovery_travel_m: float = 20.0
    recovery_motion_error_m: float = 12.0
    recovery_stationary_duration_s: int = 16
    recovery_stationary_fixes: int = 5
    recovery_stationary_speed_mps: float = 0.75
    recovery_jump_m: float = 60.0
    recovery_initial_sigma_m: float = 15.0


@dataclass(frozen=True)
class KafkaSettings:
    connection: dict
    input_topic: str
    output_topic: str
    group: str


def required(name):
    if not (value := os.environ.get(name)):
        raise ValueError(f"Missing setting {name}")
    return value


def filter_settings():
    name = "PHYSICS_SETTINGS"
    try:
        overrides = json.loads(os.environ.get(name) or "{}")
    except (ValueError, RecursionError):
        raise ValueError(f"{name} must be a JSON object") from None
    defaults = {field.name: field.default for field in fields(FilterSettings)}
    if not isinstance(overrides, dict) or overrides.keys() - defaults.keys():
        raise ValueError(f"{name} must use known filter setting names")
    for key, value in overrides.items():
        if (type(value) not in (int, float) or not 0.000001 <= value <= 1_000_000
                or (type(defaults[key]) is int and type(value) is not int)):
            raise ValueError(f"Invalid {name}.{key}; use a positive finite value of the documented type")
    settings = FilterSettings(**overrides)
    if (
        settings.reacquire_fixes < 2
        or settings.reacquire_max_residual_m < settings.max_residual_m
        or settings.stationary_speed_mps >= settings.max_speed_mps
        or settings.recovery_stationary_duration_s < settings.recovery_duration_s
    ):
        raise ValueError("Invalid relationship among physics thresholds")
    return settings


def load_settings():
    load_dotenv(Path(__file__).resolve().parents[2] / ".env")
    protocol = (os.environ.get("KAFKA_SECURITY_PROTOCOL") or "SASL_PLAINTEXT").upper()
    if protocol not in {"SASL_PLAINTEXT", "SASL_SSL"}:
        raise ValueError("KAFKA_SECURITY_PROTOCOL must be SASL_PLAINTEXT or SASL_SSL")
    connection = {
        "bootstrap.servers": required("KAFKA_BOOTSTRAP_SERVERS"),
        "security.protocol": protocol,
        "sasl.mechanism": os.environ.get("KAFKA_SASL_MECHANISM") or "SCRAM-SHA-512",
        "sasl.username": required("KAFKA_USERNAME"),
        "sasl.password": required("KAFKA_PASSWORD"),
    }
    if protocol == "SASL_SSL" and (ca_location := os.environ.get("KAFKA_SSL_CA_LOCATION")):
        connection["ssl.ca.location"] = ca_location
    input_topic = os.environ.get("KAFKA_ENRICHED_TOPIC") or "r3ge_enriched_telemetry"
    output_topic = os.environ.get("KAFKA_PHYSICS_RESULTS_TOPIC") or "r3ge_physics_results"
    forbidden = {"r3ge_ground_truth", os.environ.get("KAFKA_GROUND_TRUTH_TOPIC")}
    if input_topic == output_topic or {input_topic, output_topic} & forbidden:
        raise ValueError("Physics topics must be distinct and cannot use the ground-truth topic")
    group = os.environ.get("KAFKA_PHYSICS_GROUP") or "r3ge_physics"
    return KafkaSettings(connection, input_topic, output_topic, group), filter_settings()
