"""Per-vehicle dead reckoning and gated scalar-covariance position filter."""

from collections import deque
from dataclasses import dataclass, field
import math

from services.physics.geometry import angle_difference, displacement, east_north, move


@dataclass(frozen=True)
class Fix:
    position: tuple
    timestamp: int
    east_m: float
    north_m: float
    wheel_path_m: float
    motion_epoch: int
    interpolation_variance: float


@dataclass
class VehicleState:
    event_id: str | None = None
    timestamp: int | None = None
    position: tuple | None = None
    variance: float | None = None
    speed_mps: float | None = None
    heading_rad: float | None = None
    previous_wheel: bool = False
    previous_heading_observed: bool = False
    east_m: float = 0.0
    north_m: float = 0.0
    wheel_path_m: float = 0.0
    motion_epoch: int = 0
    interpolation_variance: float = 0.0
    reference: Fix | None = None
    accepted: Fix | None = None
    anchors: deque = field(default_factory=deque)
    repeat_position: tuple | None = None
    repeat_travel_m: float = 0.0
    candidate: Fix | None = None
    candidate_count: int = 0
    rejected_count: int = 0


def coordinates(position):
    return None if position is None else {"lat": position[0], "lon": position[1]}


def motion_error(reference, fix):
    gps_east, gps_north = east_north(*displacement(reference.position, fix.position))
    return math.hypot(gps_east - (fix.east_m - reference.east_m), gps_north - (fix.north_m - reference.north_m))


def interpolation_sigma(reference, fix):
    return math.sqrt(fix.interpolation_variance - reference.interpolation_variance)


class Localizer:
    def __init__(self, settings):
        self.settings = settings
        self.vehicles = {}

    def predict(self, state, event, seconds, warnings):
        settings = self.settings
        previous_speed, previous_heading = state.speed_mps, state.heading_rad
        speed, heading = event.speed_mps, event.heading_rad
        known_gap = seconds > settings.max_gap_s

        if speed is None and previous_speed is not None and not known_gap:
            acceleration = event.acceleration_mps2 or 0.0
            speed = max(0.0, min(settings.max_speed_mps, previous_speed + acceleration * seconds))
        if speed is not None and speed < settings.stationary_speed_mps:
            speed = 0.0

        if previous_heading is not None and not known_gap:
            if event.yaw_rate_radps is not None:
                gyro_heading = (previous_heading + event.yaw_rate_radps * seconds) % math.tau
                # Heading is an absolute observation. Gyro is the rate at the trigger.
                heading = gyro_heading if heading is None else (
                    heading + 0.2 / max(1, seconds) * angle_difference(gyro_heading, heading)
                ) % math.tau
            elif heading is None:
                heading = previous_heading

        complete_motion = (
            state.previous_wheel and event.speed_mps is not None and state.previous_heading_observed
            and (event.heading_rad is not None or event.yaw_rate_radps is not None)
        )
        travel_m = 0.0
        interpolation_sigma_m = settings.interpolation_sigma_mps2 * seconds * max(0, seconds - 1)
        if known_gap:
            warnings.append("sampling_gap")
        elif seconds and speed is not None and heading is not None:
            start_speed = speed if previous_speed is None else previous_speed
            start_heading = heading if previous_heading is None else previous_heading
            travel_m = (start_speed + speed) * seconds / 2
            half_turn = angle_difference(heading, start_heading) / 2
            chord_m = travel_m * (math.sin(half_turn) / half_turn if half_turn else 1)
            bearing = start_heading + half_turn
            east_m, north_m = east_north(chord_m, bearing)
            state.east_m += east_m
            state.north_m += north_m
            if state.position is not None:
                state.position = move(state.position, bearing, chord_m)

        if seconds:
            interpolation = interpolation_sigma_m ** 2
            if known_gap or not complete_motion:
                state.motion_epoch += 1
                state.anchors.clear()
                state.repeat_position = None
                state.repeat_travel_m = 0
            else:
                state.wheel_path_m += travel_m
                state.interpolation_variance += interpolation
            if state.variance is not None:
                variance = settings.process_sigma_m_per_sqrt_s ** 2 * seconds
                if known_gap:
                    variance += (settings.gap_sigma_mps * seconds) ** 2
                else:
                    variance += (settings.wheel_sigma_mps * seconds) ** 2
                    variance += (math.radians(settings.heading_sigma_deg) * travel_m) ** 2
                    variance += interpolation
                    if not complete_motion:
                        variance += (settings.missing_motion_sigma_mps * seconds) ** 2
                state.variance += variance
        state.speed_mps = speed
        state.heading_rad = heading
        state.previous_wheel = event.speed_mps is not None
        state.previous_heading_observed = event.heading_rad is not None or (
            state.previous_heading_observed and event.yaw_rate_radps is not None and not known_gap
        )
        if complete_motion and not known_gap:
            # A repeated fix is evidence of a freeze only when movement also has support.
            return max(0.0, travel_m - 2 * interpolation_sigma_m)
        return 0.0

    def update_gps(self, state, event, travel_m):
        settings = self.settings
        result = {
            "gps_status": "unavailable",
            "gps_accepted": False,
            "gps_residual_m": None,
            "gps_implied_speed_mps": None,
            "wheel_speed_disagreement_mps": None,
            "normalized_innovation": None,
            "drift_residual_m": None,
            "anomaly_score": 0.0,
            "rejection_reasons": [],
        }
        reasons = result["rejection_reasons"]
        if event.fix is None:
            state.candidate, state.candidate_count = None, 0
            state.repeat_position, state.repeat_travel_m = None, 0
            reasons.append("gps_unavailable" if event.gps_valid else "invalid_gps_measurement")
            result["anomaly_score"] = 1.0
            if not event.gps_valid:
                state.rejected_count += 1
                result["gps_status"] = "rejected"
            return result

        fix = Fix(
            event.fix, event.timestamp, state.east_m, state.north_m, state.wheel_path_m,
            state.motion_epoch, state.interpolation_variance,
        )
        if state.position is None:
            state.position = fix.position
            state.variance = settings.initial_sigma_m ** 2
            state.reference = fix
            state.anchors.append(fix)
            state.repeat_position = fix.position
            state.rejected_count = 0
            result["gps_status"] = "bootstrap_unverified"
            return result

        reference = state.reference
        elapsed = event.timestamp - reference.timestamp
        reacquiring = (
            elapsed >= settings.reacquire_after_s or elapsed > settings.max_gap_s
            or state.rejected_count >= settings.reacquire_fixes
        )
        residual, bearing = displacement(state.position, fix.position)
        gps_variance = settings.gps_sigma_m ** 2
        innovation = residual / math.sqrt(state.variance + gps_variance)
        same_motion_epoch = reference.motion_epoch == fix.motion_epoch
        sparse_sigma = interpolation_sigma(reference, fix) if same_motion_epoch else 0.0
        residual_limit = settings.reacquire_max_residual_m if reacquiring else min(
            settings.reacquire_max_residual_m,
            math.hypot(settings.max_residual_m, settings.innovation_limit * sparse_sigma),
        )
        ratios = [residual / residual_limit, innovation / settings.innovation_limit]
        result["gps_residual_m"] = residual
        result["normalized_innovation"] = innovation
        if residual > residual_limit:
            reasons.append("position_residual")
        if innovation > settings.innovation_limit:
            reasons.append("normalized_innovation")

        gps_speed = displacement(reference.position, fix.position)[0] / elapsed
        jitter_m = 3 * math.sqrt(2) * settings.gps_sigma_m
        speed_limit = settings.max_speed_mps + jitter_m / elapsed
        result["gps_implied_speed_mps"] = gps_speed
        ratios.append(gps_speed / speed_limit)
        if gps_speed > speed_limit:
            reasons.append("gps_implied_speed")

        if same_motion_epoch:
            wheel_speed = (fix.wheel_path_m - reference.wheel_path_m) / elapsed
            result["wheel_speed_disagreement_mps"] = abs(gps_speed - wheel_speed)
            # GPS measures a chord. Compare it with the motion-derived chord when gating turns.
            chord_speed = math.hypot(fix.east_m - reference.east_m, fix.north_m - reference.north_m) / elapsed
            limit = settings.wheel_disagreement_mps + (jitter_m + 2 * sparse_sigma) / elapsed
            mismatch = abs(gps_speed - chord_speed)
            ratios.append(mismatch / limit)
            if mismatch > limit:
                reasons.append("wheel_speed_disagreement")

        if state.repeat_position is not None and displacement(state.repeat_position, fix.position)[0] <= settings.freeze_tolerance_m:
            state.repeat_travel_m += travel_m
            if state.repeat_travel_m >= settings.freeze_travel_m:
                reasons.append("potential_gps_freeze")
                ratios.append(2.0)
        else:
            state.repeat_position, state.repeat_travel_m = fix.position, 0.0

        while state.anchors and event.timestamp - state.anchors[0].timestamp > settings.drift_window_s:
            state.anchors.popleft()
        if state.anchors:
            # The odometry baseline is independent of each GPS correction.
            anchor = state.anchors[0]
            delta = motion_error(anchor, fix)
            limit = self.motion_window_limit(anchor, fix)
            result["drift_residual_m"] = delta
            ratios.append(delta / limit)
            if delta > limit:
                reasons.append("motion_window_disagreement")

        if reasons:
            state.candidate, state.candidate_count = None, 0
        elif reacquiring:
            if state.candidate is None or state.candidate.motion_epoch != fix.motion_epoch:
                state.candidate_count = 1
            elif motion_error(state.candidate, fix) <= self.motion_window_limit(state.candidate, fix):
                state.candidate_count += 1
            else:
                reasons.append("reacquisition_motion_disagreement")
                state.candidate_count = 1
            state.candidate = fix
            if state.candidate_count < settings.reacquire_fixes:
                reasons.append("reacquisition_pending")

        result["anomaly_score"] = min(1.0, max(max(ratios) / 2, 0.5 if reasons else 0.0))
        if reasons:
            result["gps_status"] = "rejected"
            state.rejected_count += 1
            return result

        gain = state.variance / (state.variance + gps_variance)
        state.position = move(state.position, bearing, gain * residual)
        state.variance = gain * gps_variance
        state.reference = state.accepted = fix
        state.anchors.append(fix)
        state.candidate, state.candidate_count = None, 0
        state.rejected_count = 0
        result["gps_status"] = "accepted"
        result["gps_accepted"] = True
        return result

    def motion_window_limit(self, anchor, fix):
        # Sparse endpoint measurements are less informative about the path between them.
        return math.hypot(
            self.settings.drift_limit_m, self.settings.innovation_limit * interpolation_sigma(anchor, fix)
        )

    def process(self, event):
        state = self.vehicles.setdefault(event.vehicle_id, VehicleState())
        if event.event_id == state.event_id or (state.timestamp is not None and event.timestamp <= state.timestamp):
            return None
        seconds = event.timestamp - state.timestamp if state.timestamp is not None else 0
        warnings = [
            name for name, value in (
                ("wheel_speed_missing", event.speed_mps), ("heading_missing", event.heading_rad),
                ("acceleration_missing", event.acceleration_mps2), ("yaw_rate_missing", event.yaw_rate_radps),
            ) if value is None
        ]
        travel_m = self.predict(state, event, seconds, warnings)
        predicted = state.position
        gps = self.update_gps(state, event, travel_m)
        state.event_id, state.timestamp = event.event_id, event.timestamp
        mode = "dead-reckoning"
        if state.position is None:
            mode = "uninitialized"
        elif gps["gps_status"] in {"accepted", "bootstrap_unverified"}:
            mode = "GPS-assisted"
        return {
            "eventId": event.event_id,
            "vehicleId": event.vehicle_id,
            "timestamp": event.timestamp,
            "gps": {"lat": event.reported_lat, "lon": event.reported_lon, "available": event.available},
            "predicted_position": coordinates(predicted),
            "estimated_position": coordinates(state.position),
            "estimated_speed_mps": state.speed_mps,
            "estimated_heading_deg": math.degrees(state.heading_rad) % 360 if state.heading_rad is not None else None,
            "position_uncertainty_m": math.sqrt(state.variance) if state.variance is not None else None,
            "localization_mode": mode,
            "time_since_last_accepted_gps_s": event.timestamp - state.accepted.timestamp if state.accepted else None,
            "consecutive_rejected_gps": state.rejected_count,
            "motion_warnings": warnings,
            **gps,
        }
