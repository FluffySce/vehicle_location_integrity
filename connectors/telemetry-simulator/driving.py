"""Seeded autonomous driving targets for the bicycle model."""

from math import atan
from random import Random

from motion import TICKS_PER_SECOND, VehicleState


class Driver:
    def __init__(self, rng: Random, wheelbase_m: float) -> None:
        self.rng = rng
        self.wheelbase_m = wheelbase_m
        self.phase = "stopped"
        self.phase_end_tick = 0
        self.cruise_speed = 0.0
        self.turn_speed = 0.0
        self.turn_acceleration = 0.0

    def targets(self, tick: int, state: VehicleState) -> tuple[float, float, bool]:
        if self.phase == "braking" and state.speed_mps == 0:
            self.phase = "stopped"
            self.phase_end_tick = tick + self.rng.randint(3, 6) * TICKS_PER_SECOND
        elif tick >= self.phase_end_tick:
            if self.phase == "stopped":
                self.phase = "accelerating"
                self.cruise_speed = self.rng.uniform(12.0, 17.0)
                self.phase_end_tick = tick + self.rng.randint(9, 12) * TICKS_PER_SECOND
            elif self.phase == "accelerating":
                self.phase = "cruising"
                self.phase_end_tick = tick + self.rng.randint(5, 10) * TICKS_PER_SECOND
            elif self.phase == "cruising":
                self.phase = "turning"
                self.turn_speed = self.rng.uniform(7.0, 10.0)
                self.turn_acceleration = self.rng.choice((-1, 1)) * self.rng.uniform(1.5, 2.3)
                self.phase_end_tick = tick + self.rng.randint(5, 8) * TICKS_PER_SECOND
            elif self.phase == "turning":
                self.phase = "braking"

        if self.phase == "stopped":
            return 0.0, 0.0, False
        if self.phase == "braking":
            return 0.0, 0.0, True
        if self.phase == "turning":
            speed = max(state.speed_mps, self.turn_speed)
            steering = atan(self.wheelbase_m * self.turn_acceleration / speed**2)
            return self.turn_speed, steering, True
        return self.cruise_speed, 0.0, True
