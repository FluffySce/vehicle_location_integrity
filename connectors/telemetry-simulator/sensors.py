"""Project one vehicle state into clean and noisy GPS and CAN readings."""

from dataclasses import dataclass
from math import degrees
from random import Random

from motion import LocalFrame, VehicleState


@dataclass(frozen=True)
class Noise:
    gps_position_m: float = 1.5  # Per horizontal axis.
    gps_speed_mps: float = 0.15
    gps_heading_deg: float = 1.0
    wheel_speed_mps: float = 0.05
    steering_deg: float = 0.25
    yaw_rate_rad_s: float = 0.01
    longitudinal_accel_mps2: float = 0.08
    odometer_m: float = 0.02  # Per nonzero sampled distance increment.


class Sensors:
    def __init__(self, frame: LocalFrame, noise: Noise, rng: Random) -> None:
        self.frame = frame
        self.noise = noise
        self.rng = rng
        self.last_clean_odometer_m = 0.0
        self.measured_odometer_m = 0.0

    def sample(self, state: VehicleState) -> tuple[dict, dict]:
        latitude, longitude = self.frame.to_wgs84(state.east_m, state.north_m)
        heading = (90 - degrees(state.heading_rad)) % 360
        steering = degrees(state.steering_rad)
        clean = {
            "gps": {
                "latitude_deg": latitude,
                "longitude_deg": longitude,
                "speed_mps": state.speed_mps,
                "heading_deg": heading,
            },
            "can": {
                "wheel_speed_mps": state.speed_mps,
                "steering_angle_deg": steering,
                "yaw_rate_rad_s": state.yaw_rate_rad_s,
                "longitudinal_accel_mps2": state.acceleration_mps2,
                "odometer_m": state.odometer_m,
                "ignition": state.ignition,
            },
        }

        noise = self.noise
        gaussian = self.rng.gauss
        latitude, longitude = self.frame.to_wgs84(
            state.east_m + gaussian(0, noise.gps_position_m),
            state.north_m + gaussian(0, noise.gps_position_m),
        )
        distance = state.odometer_m - self.last_clean_odometer_m
        if distance > 0:
            self.measured_odometer_m += max(0.0, distance + gaussian(0, noise.odometer_m))
        self.last_clean_odometer_m = state.odometer_m

        measured = {
            "gps": {
                "latitude_deg": latitude,
                "longitude_deg": longitude,
                "speed_mps": max(0.0, state.speed_mps + gaussian(0, noise.gps_speed_mps)),
                "heading_deg": (heading + gaussian(0, noise.gps_heading_deg)) % 360,
            },
            "can": {
                "wheel_speed_mps": max(0.0, state.speed_mps + gaussian(0, noise.wheel_speed_mps)),
                "steering_angle_deg": steering + gaussian(0, noise.steering_deg),
                "yaw_rate_rad_s": state.yaw_rate_rad_s + gaussian(0, noise.yaw_rate_rad_s),
                "longitudinal_accel_mps2": (
                    state.acceleration_mps2 + gaussian(0, noise.longitudinal_accel_mps2)
                ),
                "odometer_m": self.measured_odometer_m,
                "ignition": state.ignition,
            },
        }
        return measured, clean
