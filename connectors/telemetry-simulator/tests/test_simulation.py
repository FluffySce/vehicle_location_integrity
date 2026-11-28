import os
import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from fractions import Fraction
from unittest.mock import patch
from uuid import UUID

from config import Config
from sensors import Noise
from simulation import Simulation


START = datetime(2026, 1, 1, tzinfo=UTC)


def frames(simulation, count):
    while simulation.sequence_id < count:
        events = simulation.step()
        if events:
            yield events


def without_run_ids(events):
    return [
        {**event, "meta": {k: v for k, v in event["meta"].items() if k != "simulation_run_id"}}
        for event in events
    ]


class SimulationTests(unittest.TestCase):
    def setUp(self):
        with patch.dict(os.environ, {}, clear=True):
            self.config = Config.from_env()

    def test_same_seed_reproduces_driving_and_noise_with_a_fresh_run_id(self):
        config = replace(self.config, vehicle_count=2)
        first = Simulation(config, start=START)
        second = Simulation(config, start=START)
        self.assertEqual(UUID(first.run_id).version, 4)
        self.assertNotEqual(first.run_id, second.run_id)
        for batch, repeat in zip(frames(first, 80), frames(second, 80), strict=True):
            self.assertEqual(without_run_ids(batch), without_run_ids(repeat))

    def test_telemetry_and_ground_truth_have_matched_metadata_and_separate_readings(self):
        config = replace(self.config, vehicle_count=2)
        first, second = list(frames(Simulation(config, start=START), 2))
        for sequence, batch in enumerate((first, second), start=1):
            self.assertEqual(len(batch), 4)
            for index in range(0, len(batch), 2):
                measured, clean = batch[index : index + 2]
                self.assertEqual(measured["meta"], clean["meta"])
                self.assertIsNot(measured["meta"], clean["meta"])
                self.assertEqual(measured["meta"]["vehicle_id"], f"vehicle-{index // 2 + 1:03d}")
                self.assertEqual(measured["meta"]["sequence_id"], sequence)
                self.assertEqual(
                    measured["meta"]["timestamp"], f"2026-01-01T00:00:0{sequence}.000Z"
                )
                self.assertEqual(measured["stream"], "telemetry")
                self.assertEqual(clean["stream"], "ground_truth")
                self.assertEqual(clean["gps"]["speed_mps"], clean["can"]["wheel_speed_mps"])
                self.assertNotEqual(measured["gps"], clean["gps"])
                self.assertNotEqual(measured["can"], clean["can"])
                self.assertEqual(measured["can"]["ignition"], clean["can"]["ignition"])

    def test_changing_sensor_noise_leaves_the_driving_trajectory_unchanged(self):
        noisy = Simulation(self.config, start=START)
        quiet = Simulation(
            replace(self.config, noise=Noise(0, 0, 0, 0, 0, 0, 0, 0)), start=START
        )
        for noisy_pair, quiet_pair in zip(frames(noisy, 70), frames(quiet, 70), strict=True):
            self.assertEqual(without_run_ids(noisy_pair[1:]), without_run_ids(quiet_pair[1:]))
            for sensor in ("gps", "can"):
                self.assertEqual(quiet_pair[0][sensor], quiet_pair[1][sensor])

    def test_autonomous_drive_turn_stop_restart_and_odometer_holds_when_stopped(self):
        run = Simulation(self.config, start=START)
        phases = []
        last_odometer = 0.0
        last_clean_odometer = 0.0
        for pair in frames(run, 90):
            measured, clean = (event["can"] for event in pair)
            phase = run.vehicles[0].driver.phase
            if not phases or phase != phases[-1]:
                phases.append(phase)
            if not clean["ignition"]:
                self.assertEqual(clean["wheel_speed_mps"], 0)
                self.assertEqual(clean["yaw_rate_rad_s"], 0)
                if clean["odometer_m"] == last_clean_odometer:
                    self.assertEqual(measured["odometer_m"], last_odometer)
            self.assertGreaterEqual(measured["odometer_m"], last_odometer)
            last_odometer = measured["odometer_m"]
            last_clean_odometer = clean["odometer_m"]
        self.assertEqual(
            phases[:6], ["accelerating", "cruising", "turning", "braking", "stopped", "accelerating"]
        )

    def test_three_hz_samples_on_ticks_without_rate_drift(self):
        config = replace(self.config, publish_hz=Fraction(3))
        run = Simulation(config, start=START)
        times = [
            datetime.fromisoformat(batch[0]["meta"]["timestamp"]) - START
            for batch in frames(run, 9)
        ]
        self.assertEqual(
            times[:3],
            [timedelta(milliseconds=350), timedelta(milliseconds=700), timedelta(seconds=1)],
        )
        self.assertEqual(times[-1], timedelta(seconds=3))
