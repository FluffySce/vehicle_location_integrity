"""Advance the fleet and generate matched event pairs on simulation ticks."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from random import Random
from uuid import uuid4

from config import Config
from driving import Driver
from motion import STEP_MS, TICKS_PER_SECOND, BicycleModel, VehicleState
from sensors import Sensors


@dataclass
class Vehicle:
    vehicle_id: str
    driver: Driver
    sensors: Sensors
    state: VehicleState


class Simulation:
    def __init__(self, config: Config, *, start: datetime | None = None) -> None:
        self.start = start.astimezone(UTC) if start is not None else datetime.now(UTC)
        self.run_id = str(uuid4())
        self.tick = 0
        self.sequence_id = 0
        self.model = BicycleModel(config.wheelbase_m)
        self.ticks_per_frame = TICKS_PER_SECOND / config.publish_hz
        self.vehicles = [
            Vehicle(
                vehicle_id=f"vehicle-{index + 1:03d}",
                driver=Driver(Random(f"{config.seed}:drive:{index}"), config.wheelbase_m),
                sensors=Sensors(config.origin, config.noise, Random(f"{config.seed}:sensor:{index}")),
                state=VehicleState(north_m=8.0 * index),
            )
            for index in range(config.vehicle_count)
        ]

    def step(self) -> list[dict]:
        for vehicle in self.vehicles:
            targets = vehicle.driver.targets(self.tick, vehicle.state)
            vehicle.state = self.model.step(vehicle.state, *targets)
        self.tick += 1

        if self.tick < (self.sequence_id + 1) * self.ticks_per_frame:
            return []

        self.sequence_id += 1
        time = self.start + timedelta(milliseconds=self.tick * STEP_MS)
        timestamp = time.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        events = []
        for vehicle in self.vehicles:
            measured, clean = vehicle.sensors.sample(vehicle.state)
            meta = {
                "vehicle_id": vehicle.vehicle_id,
                "sequence_id": self.sequence_id,
                "simulation_run_id": self.run_id,
                "timestamp": timestamp,
            }
            for stream, readings in (("telemetry", measured), ("ground_truth", clean)):
                events.append(
                    {"schema_version": "1.0", "stream": stream, "meta": meta.copy(), **readings}
                )
        return events
