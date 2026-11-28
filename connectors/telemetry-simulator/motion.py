"""Rear-axle kinematic bicycle model and local WGS84 coordinates."""

from dataclasses import dataclass, field
from math import atan2, cos, degrees, hypot, radians, sin, sqrt, tan, tau

STEP_MS = 50
STEP_S = STEP_MS / 1000
TICKS_PER_SECOND = 1000 // STEP_MS
MAX_ACCELERATION = 2.2  # m/s²
MAX_BRAKING = 3.0  # m/s²
MAX_JERK = 3.0  # m/s³
MAX_STEERING = radians(30)
MAX_STEERING_RATE = radians(25)  # rad/s

WGS84_A = 6378137.0
WGS84_E2 = 1 / 298.257223563 * (2 - 1 / 298.257223563)


def approach(value: float, target: float, limit: float) -> float:
    return value + max(-limit, min(limit, target - value))


@dataclass(frozen=True)
class VehicleState:
    east_m: float = 0.0
    north_m: float = 0.0
    heading_rad: float = 0.0  # Counterclockwise from east.
    speed_mps: float = 0.0
    steering_rad: float = 0.0
    yaw_rate_rad_s: float = 0.0
    acceleration_mps2: float = 0.0
    odometer_m: float = 0.0
    ignition: bool = True


@dataclass(frozen=True)
class BicycleModel:
    wheelbase_m: float = 2.7

    def step(
        self,
        state: VehicleState,
        target_speed_mps: float,
        target_steering_rad: float,
        ignition: bool = True,
    ) -> VehicleState:
        speed_error = target_speed_mps - state.speed_mps
        desired_acceleration = max(-MAX_BRAKING, min(MAX_ACCELERATION, 1.3 * speed_error))
        # Finish the last few centimeters per second of braking within a finite time.
        if target_speed_mps == 0 and state.speed_mps > 0:
            desired_acceleration = min(desired_acceleration, -0.12)

        acceleration = approach(
            state.acceleration_mps2, desired_acceleration, MAX_JERK * STEP_S
        )
        speed = max(0.0, state.speed_mps + acceleration * STEP_S)
        steering = approach(
            state.steering_rad,
            max(-MAX_STEERING, min(MAX_STEERING, target_steering_rad)),
            MAX_STEERING_RATE * STEP_S,
        )

        distance = (state.speed_mps + speed) / 2 * STEP_S
        curvature = tan((state.steering_rad + steering) / 2) / self.wheelbase_m
        half_turn = distance * curvature / 2
        mid_heading = state.heading_rad + half_turn
        chord = distance * (sin(half_turn) / half_turn if half_turn else 1.0)
        return VehicleState(
            east_m=state.east_m + chord * cos(mid_heading),
            north_m=state.north_m + chord * sin(mid_heading),
            heading_rad=(state.heading_rad + 2 * half_turn) % tau,
            speed_mps=speed,
            steering_rad=steering,
            yaw_rate_rad_s=speed * tan(steering) / self.wheelbase_m,
            acceleration_mps2=(speed - state.speed_mps) / STEP_S,
            odometer_m=state.odometer_m + distance,
            ignition=ignition,
        )


@dataclass(frozen=True)
class LocalFrame:
    latitude_deg: float
    longitude_deg: float
    _origin: tuple[float, float, float] = field(init=False, repr=False)
    _east: tuple[float, float, float] = field(init=False, repr=False)
    _north: tuple[float, float, float] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        lat, lon = radians(self.latitude_deg), radians(self.longitude_deg)
        sin_lat, cos_lat = sin(lat), cos(lat)
        sin_lon, cos_lon = sin(lon), cos(lon)
        radius = WGS84_A / sqrt(1 - WGS84_E2 * sin_lat**2)
        object.__setattr__(
            self,
            "_origin",
            (
                radius * cos_lat * cos_lon,
                radius * cos_lat * sin_lon,
                radius * (1 - WGS84_E2) * sin_lat,
            ),
        )
        object.__setattr__(self, "_east", (-sin_lon, cos_lon, 0.0))
        object.__setattr__(self, "_north", (-sin_lat * cos_lon, -sin_lat * sin_lon, cos_lat))

    def to_wgs84(self, east_m: float, north_m: float) -> tuple[float, float]:
        # Place the point on the origin's tangent plane in Earth-centered coordinates.
        x, y, z = (
            origin + east_m * east + north_m * north
            for origin, east, north in zip(self._origin, self._east, self._north)
        )
        horizontal = hypot(x, y)
        lat = atan2(z, horizontal * (1 - WGS84_E2))
        for _ in range(8):
            sin_lat = sin(lat)
            radius = WGS84_A / sqrt(1 - WGS84_E2 * sin_lat**2)
            lat = atan2(z + WGS84_E2 * radius * sin_lat, horizontal)
        lon = (degrees(atan2(y, x)) + 180) % 360 - 180
        return degrees(lat), lon
