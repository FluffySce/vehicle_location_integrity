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
    speed_mps: float | None = None


@dataclass
class RecoveryTrack:
    first: Fix
    last: Fix
    count: int = 1
    stationary: bool = True
    east_sum_m: float = 0.0
    north_sum_m: float = 0.0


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
    recovery: RecoveryTrack | None = None
    suspect: Fix | None = None
    recovering: bool = False
    interrupted: bool = False
    provisional: bool = False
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
        sampling_gap = seconds > settings.max_gap_s
        beyond_prediction = seconds > max(settings.max_gap_s, settings.max_prediction_s)

        if speed is None and previous_speed is not None and not sampling_gap:
            acceleration = event.acceleration_mps2 or 0.0
            speed = max(0.0, min(settings.max_speed_mps, previous_speed + acceleration * seconds))
        if speed is not None and speed < settings.stationary_speed_mps:
            speed = 0.0

        if previous_heading is not None and not beyond_prediction:
            if event.yaw_rate_radps is not None:
                gyro_heading = (previous_heading + event.yaw_rate_radps * seconds) % math.tau
                # Heading is an absolute observation. Gyro is the rate at the trigger.
                heading = gyro_heading if heading is None else (
                    heading + 0.2 / max(1, seconds) * angle_difference(gyro_heading, heading)
                ) % math.tau
            elif heading is None and not sampling_gap:
                heading = previous_heading

        complete_motion = (
            state.previous_wheel and event.speed_mps is not None and state.previous_heading_observed
            and (event.heading_rad is not None or event.yaw_rate_radps is not None)
        )
        travel_m = 0.0
        interpolation_sigma_m = settings.interpolation_sigma_mps2 * seconds * max(0, seconds - 1)
        if sampling_gap:
            warnings.append("sampling_gap")
        if beyond_prediction:
            # The next sensor endpoint is too distant to represent the missing interval.
            if state.position is not None and state.previous_heading_observed and state.previous_wheel:
                horizon = min(settings.max_gap_s, settings.max_prediction_s)
                state.position = move(state.position, previous_heading, previous_speed * horizon)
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
            if beyond_prediction or not complete_motion:
                state.motion_epoch += 1
                state.anchors.clear()
                state.repeat_position = None
                state.repeat_travel_m = 0
            else:
                state.wheel_path_m += travel_m
                state.interpolation_variance += interpolation
            if state.variance is not None:
                variance = settings.process_sigma_m_per_sqrt_s ** 2 * seconds
                if sampling_gap:
                    variance += (settings.gap_sigma_mps * seconds) ** 2
                if not beyond_prediction:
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
            state.previous_heading_observed and event.yaw_rate_radps is not None and not beyond_prediction
        )
        if complete_motion and not beyond_prediction:
            # A repeated fix is evidence of a freeze only when movement also has support.
            return max(0.0, travel_m - 2 * interpolation_sigma_m)
        return 0.0

    def recovery_link(self, prior, fix):
        return (
            prior.motion_epoch == fix.motion_epoch
            and 0 < fix.timestamp - prior.timestamp <= self.settings.recovery_max_link_s
            and prior.speed_mps is not None and fix.speed_mps is not None
        )

    def update_suspect(self, state, fix):
        """Carry forward a discontinuity seen directly after an accepted fix."""
        if state.suspect is not None:
            prior = state.suspect
            # A continuous offset remains suspect. Expire the comparison when continuity is lost.
            if self.recovery_link(prior, fix):
                if motion_error(prior, fix) <= self.recovery_limit(prior, fix):
                    state.suspect = fix
                    return True
            else:
                state.suspect = None
        prior = state.accepted
        if prior is not None and prior.timestamp == state.timestamp and self.recovery_link(prior, fix):
            limit = self.settings.recovery_jump_m + 3 * interpolation_sigma(prior, fix)
            if motion_error(prior, fix) > limit:
                state.suspect = fix
                return True
        return False

    def recovery_limit(self, prior, fix):
        base = self.settings.recovery_motion_error_m
        # Sparse sensors justify some extra tolerance, with a finite recovery-only bound.
        return math.hypot(base, min(base, 2 * interpolation_sigma(prior, fix)))

    def consider_recovery(self, state, fix, result, ratios):
        settings = self.settings
        track = state.recovery
        reasons = result["rejection_reasons"]
        if fix.speed_mps is None:
            reasons.append("recovery_motion_unavailable")
            state.recovery = None
            return None
        stationary = fix.speed_mps <= settings.recovery_stationary_speed_mps
        if track is None or not self.recovery_link(track.last, fix):
            state.recovery = RecoveryTrack(fix, fix, stationary=stationary)
            reasons.append("reacquisition_pending")
            return None

        gps_distance, bearing = displacement(track.first.position, fix.position)
        link_distance = displacement(track.last.position, fix.position)[0]
        seconds = fix.timestamp - track.last.timestamp
        result["gps_implied_speed_mps"] = link_distance / seconds
        wheel_speed = (fix.wheel_path_m - track.last.wheel_path_m) / seconds
        result["wheel_speed_disagreement_mps"] = abs(link_distance / seconds - wheel_speed)
        path = fix.wheel_path_m - track.first.wheel_path_m
        stationary = track.stationary and stationary
        link_ratio = motion_error(track.last, fix) / self.recovery_limit(track.last, fix)
        # A small per-step bias must also stay consistent across the whole recovery window.
        path_ratio = motion_error(track.first, fix) / self.recovery_limit(track.first, fix)
        jitter_m = 3 * math.sqrt(2) * settings.gps_sigma_m
        speed_ratio = link_distance / (settings.max_speed_mps * seconds + jitter_m)
        ratios.extend((link_ratio, path_ratio, speed_ratio))
        if max(link_ratio, path_ratio, speed_ratio) > 1 or (
            stationary and gps_distance > settings.recovery_motion_error_m
        ):
            state.recovery = RecoveryTrack(fix, fix, stationary=fix.speed_mps <= settings.recovery_stationary_speed_mps)
            reasons.extend(("reacquisition_motion_disagreement", "reacquisition_pending"))
            return None

        track.last = fix
        track.count += 1
        track.stationary = stationary
        east, north = east_north(gps_distance, bearing)
        track.east_sum_m += east
        track.north_sum_m += north
        duration = fix.timestamp - track.first.timestamp
        if stationary:
            if (track.count >= max(settings.reacquire_fixes, settings.recovery_stationary_fixes)
                    and duration >= settings.recovery_stationary_duration_s):
                mean_east = track.east_sum_m / track.count
                mean_north = track.north_sum_m / track.count
                return move(track.first.position, math.atan2(mean_east, mean_north), math.hypot(mean_east, mean_north))
        elif (track.count >= settings.reacquire_fixes and duration >= settings.recovery_duration_s
              and min(path, gps_distance) >= settings.recovery_travel_m):
            return fix.position
        reasons.append("reacquisition_pending")
        return None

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
            "recovery_status": "searching" if state.recovering else "tracking",
            "recovery_candidate_count": 0,
        }
        reasons = result["rejection_reasons"]
        if event.fix is None:
            state.recovery = None
            state.interrupted = True
            state.repeat_position, state.repeat_travel_m = None, 0
            reasons.append("gps_unavailable" if event.gps_valid else "invalid_gps_measurement")
            result["anomaly_score"] = 1.0
            if not event.gps_valid:
                state.rejected_count += 1
                result["gps_status"] = "rejected"
            return result

        fix = Fix(
            event.fix, event.timestamp, state.east_m, state.north_m, state.wheel_path_m,
            state.motion_epoch, state.interpolation_variance, event.speed_mps,
        )
        if state.position is None:
            state.position = fix.position
            state.variance = settings.initial_sigma_m ** 2
            state.reference = fix
            state.anchors.append(fix)
            state.repeat_position = fix.position
            state.rejected_count = 0
            state.interrupted = False
            result["gps_status"] = "bootstrap_unverified"
            return result

        reference = state.reference
        elapsed = event.timestamp - reference.timestamp
        residual, bearing = displacement(state.position, fix.position)
        gps_variance = settings.gps_sigma_m ** 2
        innovation = residual / math.sqrt(state.variance + gps_variance)
        ratios = [0.0]
        result["gps_residual_m"] = residual
        result["normalized_innovation"] = innovation
        if self.update_suspect(state, fix):
            reasons.append("recovery_suspect_jump")
            ratios.append(2.0)

        if state.repeat_position is not None and displacement(state.repeat_position, fix.position)[0] <= settings.freeze_tolerance_m:
            state.repeat_travel_m += travel_m
            if state.repeat_travel_m >= settings.freeze_travel_m:
                reasons.append("potential_gps_freeze")
                ratios.append(2.0)
        else:
            state.repeat_position, state.repeat_travel_m = fix.position, 0.0

        recovered = None
        if state.recovering:
            if reasons:
                state.recovery = None
            else:
                recovered = self.consider_recovery(state, fix, result, ratios)
            if state.recovery is not None:
                result["recovery_candidate_count"] = state.recovery.count
                result["recovery_status"] = "collecting"
        else:
            self.tracking_gates(state, fix, result, ratios, elapsed, residual, innovation)

        result["anomaly_score"] = min(1.0, max(max(ratios) / 2, 0.5 if reasons else 0.0))
        if reasons:
            result["gps_status"] = "rejected"
            state.rejected_count += 1
            state.interrupted = True
            return result

        if recovered is not None:
            state.position = recovered
            state.variance = max(settings.recovery_initial_sigma_m, settings.gps_sigma_m) ** 2
            state.anchors.clear()
            state.provisional = True
            result["recovery_status"] = "reanchored"
        else:
            gain = state.variance / (state.variance + gps_variance)
            state.position = move(state.position, bearing, gain * residual)
            state.variance = gain * gps_variance
        state.reference = state.accepted = fix
        state.anchors.append(fix)
        state.recovery, state.recovering, state.interrupted = None, False, False
        state.suspect = None
        state.rejected_count = 0
        result["gps_status"] = "accepted"
        result["gps_accepted"] = True
        return result

    def tracking_gates(self, state, fix, result, ratios, elapsed, residual, innovation):
        settings = self.settings
        reference = state.reference
        reasons = result["rejection_reasons"]
        same_motion_epoch = reference.motion_epoch == fix.motion_epoch
        sparse_sigma = interpolation_sigma(reference, fix) if same_motion_epoch else 0.0
        residual_limit = min(
            settings.reacquire_max_residual_m,
            math.hypot(settings.max_residual_m, settings.innovation_limit * sparse_sigma),
        )
        ratios.extend((residual / residual_limit, innovation / settings.innovation_limit))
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

        while state.anchors and fix.timestamp - state.anchors[0].timestamp > settings.drift_window_s:
            state.anchors.popleft()
        if state.anchors:
            anchor = state.anchors[0]
            delta = motion_error(anchor, fix)
            limit = self.motion_window_limit(anchor, fix)
            result["drift_residual_m"] = delta
            ratios.append(delta / limit)
            if delta > limit:
                reasons.append("motion_window_disagreement")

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
        if state.reference is not None:
            age = event.timestamp - state.reference.timestamp
            state.recovering = (
                state.recovering or age >= self.settings.stale_after_s
                or state.variance >= self.settings.recovery_uncertainty_m ** 2
                or state.rejected_count >= self.settings.recovery_rejections
                or (state.interrupted and age >= self.settings.reacquire_after_s)
            )
        gps = self.update_gps(state, event, travel_m)
        state.event_id, state.timestamp = event.event_id, event.timestamp
        mode = "dead-reckoning"
        if state.position is None:
            mode = "uninitialized"
            confidence = "uninitialized"
            gps["recovery_status"] = "uninitialized"
        elif gps["gps_status"] in {"accepted", "bootstrap_unverified"}:
            mode = "GPS-assisted"
        if state.position is not None:
            confidence = (
                "stale" if state.recovering else "provisional" if state.provisional
                else "bootstrap_unverified" if state.accepted is None else "tracking"
            )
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
            "estimate_stale": state.recovering,
            "position_confidence": confidence,
            "time_since_last_accepted_gps_s": event.timestamp - state.accepted.timestamp if state.accepted else None,
            "consecutive_rejected_gps": state.rejected_count,
            "motion_warnings": warnings,
            **gps,
        }
