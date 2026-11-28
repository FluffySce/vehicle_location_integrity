import math
import unittest

from motion import (
    MAX_ACCELERATION,
    MAX_BRAKING,
    MAX_JERK,
    MAX_STEERING_RATE,
    STEP_S,
    BicycleModel,
    LocalFrame,
    VehicleState,
)


class MotionTests(unittest.TestCase):
    def setUp(self):
        self.model = BicycleModel()

    def test_straight_line(self):
        state = VehicleState(heading_rad=math.pi / 2, speed_mps=10)
        for _ in range(100):
            state = self.model.step(state, 10, 0)
        self.assertAlmostEqual(state.east_m, 0)
        self.assertAlmostEqual(state.north_m, 50)
        self.assertAlmostEqual(state.heading_rad, math.pi / 2)
        self.assertEqual(state.yaw_rate_rad_s, 0)

    def test_acceleration_and_braking(self):
        state = VehicleState()
        fastest = 0
        slowest = 0
        for target in (14, 0):
            for _ in range(240):
                previous = state
                state = self.model.step(state, target, 0)
                fastest = max(fastest, state.acceleration_mps2)
                slowest = min(slowest, state.acceleration_mps2)
                self.assertGreaterEqual(state.speed_mps, 0)
                self.assertAlmostEqual(
                    state.acceleration_mps2, (state.speed_mps - previous.speed_mps) / STEP_S
                )
                self.assertLessEqual(
                    abs(state.acceleration_mps2 - previous.acceleration_mps2),
                    MAX_JERK * STEP_S + 1e-10,
                )
            if target:
                self.assertAlmostEqual(state.speed_mps, target, places=3)
        self.assertAlmostEqual(fastest, MAX_ACCELERATION)
        self.assertAlmostEqual(slowest, -MAX_BRAKING)
        self.assertEqual(state.speed_mps, 0)
        self.assertEqual(state.acceleration_mps2, 0)

    def test_turning_and_yaw_rate(self):
        model = BicycleModel(wheelbase_m=3.2)
        for angle in (0.2, -0.2):
            with self.subTest(steering_rad=angle):
                state = VehicleState(speed_mps=8, steering_rad=angle)
                yaw_rate = state.speed_mps * math.tan(angle) / model.wheelbase_m
                for _ in range(80):
                    previous = state
                    state = model.step(state, 8, angle)
                    heading_change = math.remainder(state.heading_rad - previous.heading_rad, math.tau)
                    self.assertAlmostEqual(state.yaw_rate_rad_s, yaw_rate)
                    self.assertAlmostEqual(heading_change / STEP_S, yaw_rate)
                radius = 8 / yaw_rate
                self.assertAlmostEqual(state.east_m, radius * math.sin(yaw_rate * 4))
                self.assertAlmostEqual(state.north_m, radius * (1 - math.cos(yaw_rate * 4)))
        straight = VehicleState(speed_mps=8)
        turning = model.step(straight, 8, 0.2)
        self.assertAlmostEqual(turning.steering_rad, MAX_STEERING_RATE * STEP_S)

    def test_stationary(self):
        state = VehicleState(east_m=12, north_m=4, heading_rad=1, odometer_m=42, ignition=False)
        for _ in range(120):
            self.assertEqual(self.model.step(state, 0, 0, ignition=False), state)

    def test_odometer_tracks_arc_length(self):
        state = VehicleState(speed_mps=5, steering_rad=0.25, odometer_m=100)
        for _ in range(80):
            state = self.model.step(state, 5, 0.25)
        self.assertAlmostEqual(state.odometer_m, 120)
        self.assertLess(math.hypot(state.east_m, state.north_m), 20)

        previous = state
        state = self.model.step(state, 10, 0.25)
        self.assertAlmostEqual(
            state.odometer_m - previous.odometer_m, (previous.speed_mps + state.speed_mps) / 2 * STEP_S
        )

    def test_wgs84_coordinate_conversion(self):
        origin = LocalFrame(12.9716, 77.5946)
        latitude, longitude = origin.to_wgs84(0, 0)
        self.assertAlmostEqual(latitude, 12.9716)
        self.assertAlmostEqual(longitude, 77.5946)
        # Near the equator a 100 m east shift is ~0.000898315° of longitude
        # and a 100 m north shift is ~0.000904369° of latitude.
        latitude, longitude = LocalFrame(0, 0).to_wgs84(100, 100)
        self.assertAlmostEqual(latitude, 0.000904369, places=9)
        self.assertAlmostEqual(longitude, 0.000898315, places=9)
        self.assertLess(LocalFrame(0, 179.9999).to_wgs84(100, 0)[1], -179.99)
        self.assertTrue(all(math.isfinite(v) for v in LocalFrame(90, 0).to_wgs84(100, 100)))
