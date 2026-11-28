"""Read only localization inputs from an enriched telemetry event."""

from dataclasses import dataclass
import json
import math


def number(value, low, high):
    if type(value) in (float, int) and low <= value <= high:
        return float(value)
    return None


def nonblank(value):
    return isinstance(value, str) and bool(value.strip())


def reject_constant(_value):
    raise ValueError("Non-JSON numeric constant")


@dataclass(frozen=True)
class Observation:
    event_id: str
    vehicle_id: str
    timestamp: int
    reported_lat: float | None
    reported_lon: float | None
    available: bool
    gps_valid: bool
    speed_mps: float | None
    heading_rad: float | None
    acceleration_mps2: float | None
    yaw_rate_radps: float | None

    @property
    def fix(self):
        return (self.reported_lat, self.reported_lon) if self.available and self.gps_valid else None

    @classmethod
    def decode(cls, raw, max_speed_mps):
        try:
            data = json.loads(raw.decode("utf-8"), parse_constant=reject_constant)
            if not isinstance(data, dict):
                raise ValueError
            event_id, vehicle_id, timestamp = (data.get(name) for name in ("eventId", "vehicleId", "timestamp"))
            if (not nonblank(event_id) or not nonblank(vehicle_id)
                    or type(timestamp) is not int or not 0 < timestamp <= 253402300799):
                raise ValueError
            event_id.encode("utf-8")
            vehicle_id.encode("utf-8")
        except (AttributeError, UnicodeError, ValueError, RecursionError):
            raise ValueError("Invalid JSON or missing eventId, vehicleId or epoch-second timestamp") from None

        gps = data.get("gps")
        gps = gps if isinstance(gps, dict) else {}
        available = gps.get("available") is True
        lat = number(gps.get("lat"), -90, 90)
        lon = number(gps.get("lon"), -180, 180)
        if available:
            gps_valid = lat is not None and lon is not None
        else:
            gps_valid = (
                gps.get("available") is False and gps.get("lat") is None and gps.get("lon") is None
            )

        motion = data.get("motion")
        motion = motion if isinstance(motion, dict) else {}
        heading = number(motion.get("heading_deg"), 0, 360)
        return cls(
            event_id, vehicle_id, timestamp, lat, lon, available, gps_valid,
            number(motion.get("speed_mps"), 0, max_speed_mps),
            math.radians(heading) if heading is not None and heading < 360 else None,
            number(motion.get("acceleration_mps2"), -12, 12),
            number(motion.get("yaw_rate_radps"), -2, 2),
        )
