"""Environment-based simulator and Kafka configuration."""

import os
from dataclasses import dataclass, fields
from fractions import Fraction
from math import isfinite

from motion import TICKS_PER_SECOND, LocalFrame
from sensors import Noise


def _integer(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _number(name: str, default: float) -> float:
    try:
        result = float(os.getenv(name, str(default)))
    except ValueError as exc:
        raise ValueError(f"{name} must be a finite number") from exc
    if not isfinite(result):
        raise ValueError(f"{name} must be a finite number")
    return result


@dataclass(frozen=True)
class Config:
    output: str
    vehicle_count: int
    wheelbase_m: float
    seed: int
    publish_hz: Fraction
    origin: LocalFrame
    noise: Noise
    realtime: bool
    max_frames: int

    @classmethod
    def from_env(cls) -> "Config":
        output = os.getenv("SIM_OUTPUT", "stdout").lower()
        if output not in {"stdout", "kafka"}:
            raise ValueError("SIM_OUTPUT must be stdout or kafka")

        vehicle_count = _integer("SIM_VEHICLE_COUNT", 1)
        wheelbase_m = _number("SIM_WHEELBASE_M", 2.7)
        if vehicle_count < 1 or wheelbase_m <= 0:
            raise ValueError("SIM_VEHICLE_COUNT must be at least 1 and SIM_WHEELBASE_M positive")

        try:
            publish_hz = Fraction(os.getenv("SIM_PUBLISH_HZ", "1"))
        except (ValueError, ZeroDivisionError) as exc:
            raise ValueError("SIM_PUBLISH_HZ must be a number") from exc
        if not 0 < publish_hz <= TICKS_PER_SECOND:
            raise ValueError(f"SIM_PUBLISH_HZ must be greater than 0 and at most {TICKS_PER_SECOND}")

        lat = _number("SIM_ORIGIN_LATITUDE_DEG", 12.9716)
        lon = _number("SIM_ORIGIN_LONGITUDE_DEG", 77.5946)
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise ValueError("SIM_ORIGIN_LATITUDE_DEG and SIM_ORIGIN_LONGITUDE_DEG are out of range")

        defaults = Noise()
        noise_values = {}
        for field in fields(defaults):
            name = f"SIM_NOISE_{field.name.upper()}"
            value = _number(name, getattr(defaults, field.name))
            if value < 0:
                raise ValueError(f"{name} must be nonnegative")
            noise_values[field.name] = value

        realtime = os.getenv("SIM_REALTIME", "true").lower()
        if realtime not in {"true", "false"}:
            raise ValueError("SIM_REALTIME must be true or false")
        max_frames = _integer("SIM_MAX_FRAMES", 0)
        if max_frames < 0:
            raise ValueError("SIM_MAX_FRAMES must be nonnegative")

        return cls(
            output=output,
            vehicle_count=vehicle_count,
            wheelbase_m=wheelbase_m,
            seed=_integer("SIM_SEED", 42),
            publish_hz=publish_hz,
            origin=LocalFrame(lat, lon),
            noise=Noise(**noise_values),
            realtime=realtime == "true",
            max_frames=max_frames,
        )


def kafka_settings() -> dict:
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "").strip()
    if not servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS is required in Kafka mode")
    timeout_ms = _integer("KAFKA_MESSAGE_TIMEOUT_MS", 10000)
    if timeout_ms <= 0:
        raise ValueError("KAFKA_MESSAGE_TIMEOUT_MS must be positive")
    settings = {
        "bootstrap.servers": servers,
        "enable.idempotence": True,
        "allow.auto.create.topics": False,
        "message.timeout.ms": timeout_ms,
    }
    for property_name in (
        "security.protocol",
        "sasl.mechanisms",
        "sasl.username",
        "sasl.password",
        "ssl.ca.location",
        "ssl.certificate.location",
        "ssl.key.location",
        "ssl.key.password",
        "client.id",
    ):
        value = os.getenv(f"KAFKA_{property_name.upper().replace('.', '_')}")
        if value:
            settings[property_name] = value
    return settings
