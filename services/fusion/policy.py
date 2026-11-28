"""Explainable GPS integrity and position selection from independent engine evidence."""

from collections import OrderedDict
from dataclasses import dataclass


PROFILES = ("ml_led", "corroborated", "persistent")
DEFAULT_PROFILE = "ml_led"
HARD_REASONS = {"gps_implied_speed", "potential_gps_freeze", "recovery_suspect_jump"}
RELATIVE_REASONS = {"wheel_speed_disagreement", "motion_window_disagreement"}
QUIET_RECOVERY_REASONS = {"reacquisition_pending", "recovery_motion_unavailable"}
MOTION_WARNINGS = {"sampling_gap", "wheel_speed_missing", "heading_missing"}
DRIFT_REASONS = {
    "rolling_motion_residual", "multiscale_motion_residual", "persistent_directional_disagreement",
    "lateral_motion_disagreement", "gps_motion_at_low_wheel_speed",
}
MESSAGES = {
    "missing_physics": "Physics evidence was unavailable at join completion.",
    "missing_ml": "ML evidence was unavailable at join completion.",
    "ml_warmup": "ML had insufficient history for a decision.",
    "join_timeout": "The counterpart did not arrive within the join timeout.",
    "join_capacity": "The join finalized early to bound buffered input.",
    "identity_mismatch": "Engine results shared an event ID but disagreed on vehicle or timestamp.",
    "duplicate_source_conflict": "A source sent conflicting duplicates. The first result was used.",
    "out_of_order": "This result predates the latest vehicle state. It was assessed independently.",
    "gps_unavailable": "The observation reports GPS unavailable.",
    "invalid_gps": "The reported GPS coordinates are invalid.",
    "gps_evidence_conflict": "ML and physics disagreed on GPS validity.",
    "physics_contradiction": "Physics found a strong speed, freeze, jump, or motion contradiction.",
    "physics_disagreement": "Physics reported a weaker position or motion disagreement.",
    "ml_alert": "The ready ML detector crossed its calibrated alert threshold.",
    "ml_submodel_agreement": "Both ML submodels returned elevated scores.",
    "corroborated": "Both engines supplied evidence of GPS inconsistency.",
    "persistent_evidence": "Suspicious evidence persisted across consecutive observations.",
    "recent_alert": "A recent anomaly keeps the integrity classification cautious.",
    "recovery_pending": "Physics is gathering fixes for reacquisition.",
    "provisional_anchor": "The physics anchor is provisional or independently unverified.",
    "estimate_stale": "Physics marked its estimate stale or reported an old GPS anchor.",
    "uncertainty_too_high": "Position uncertainty is unavailable or exceeds the selection limit.",
    "anchor_risk": "Recent suspicious GPS updates may have influenced the physics estimate.",
    "no_reliable_position": "The available evidence does not support selecting a position.",
    "prediction_selected": "Motion prediction was selected using a recent corroborated anchor.",
    "prediction_uncertainty_unknown": "The available uncertainty applies to the GPS-corrected estimate.",
    "raw_gps_selected": "The accepted GPS fix was selected because the physics position was unusable.",
}


def number(value, lower=0, upper=1e12):
    return float(value) if type(value) in (float, int) and lower <= value <= upper else None


def whole(value):
    return value if type(value) is int and value >= 0 else None


def flag(value):
    return value if type(value) is bool else None


def text(value):
    return value if isinstance(value, str) and len(value) <= 128 else None


def codes(value):
    return list(dict.fromkeys(item for item in value[:24] if text(item))) if isinstance(value, list) else []


def position(value):
    if isinstance(value, dict):
        lat, lon = number(value.get("lat"), -90, 90), number(value.get("lon"), -180, 180)
        if lat is not None and lon is not None:
            return {"lat": lat, "lon": lon}
    return None


def evidence(physics, ml):
    raw = physics.get("gps")
    raw = raw if isinstance(raw, dict) else {}
    return {
        "physics_anomaly_score": number(physics.get("anomaly_score"), upper=1),
        "physics_gps_accepted": flag(physics.get("gps_accepted")),
        "physics_gps_reported_available": flag(raw.get("available")),
        "physics_gps_status": text(physics.get("gps_status")),
        "physics_localization_mode": text(physics.get("localization_mode")),
        "physics_recovery_status": text(physics.get("recovery_status")),
        "physics_recovery_candidate_count": whole(physics.get("recovery_candidate_count")),
        "physics_estimate_stale": flag(physics.get("estimate_stale")),
        "physics_position_confidence": text(physics.get("position_confidence")),
        "physics_position_uncertainty_m": number(physics.get("position_uncertainty_m")),
        "physics_gps_residual_m": number(physics.get("gps_residual_m")),
        "physics_normalized_innovation": number(physics.get("normalized_innovation")),
        "physics_time_since_last_accepted_gps_s": whole(physics.get("time_since_last_accepted_gps_s")),
        "physics_rejection_reasons": codes(physics.get("rejection_reasons")),
        "physics_motion_warnings": codes(physics.get("motion_warnings")),
        "physics_estimated_position": position(physics.get("estimated_position")),
        "physics_predicted_position": position(physics.get("predicted_position")),
        "ml_anomaly_score": number(ml.get("anomaly_score"), upper=1),
        "isolation_forest_score": number(ml.get("isolation_forest_score"), upper=1),
        "autoencoder_score": number(ml.get("autoencoder_score"), upper=1),
        "ml_model_ready": flag(ml.get("model_ready")),
        "ml_is_anomaly": flag(ml.get("is_anomaly")),
        "ml_anomaly_reasons": codes(ml.get("anomaly_reasons")),
    }


@dataclass
class VehicleState:
    timestamp: int | None = None
    smoothed: float | None = None
    weak_count: int = 0
    last_alert: int | None = None
    last_safe: int | None = None
    tainted: bool = False
    clean_count: int = 0


class Fusion:
    def __init__(self, profile=DEFAULT_PROFILE, max_vehicles=4096):
        if profile not in PROFILES:
            raise ValueError("Unknown fusion profile")
        self.profile = profile
        self.max_vehicles = max_vehicles
        self.vehicles = OrderedDict()

    def select_position(self, ev, raw, accepted, safe_update, current_alarm, stale, state, timestamp, status, reasons):
        sigma = ev["physics_position_uncertainty_m"]
        estimate, prediction = ev["physics_estimated_position"], ev["physics_predicted_position"]
        provisional = ev["physics_position_confidence"] == "provisional"
        recovery = ev["physics_recovery_status"]
        age = ev["physics_time_since_last_accepted_gps_s"]
        prior_safe = state.last_safe is not None and timestamp - state.last_safe <= 30 and not state.tainted
        # A clean historical anchor may support the current prior, before an accepted suspicious fix taints it.
        prediction_supported = prior_safe and (not accepted or timestamp - state.last_safe <= 10)
        if accepted and current_alarm:
            state.tainted, state.clean_count = True, 0
        elif safe_update:
            state.clean_count = min(3, state.clean_count + 1)
            if state.clean_count >= 3:
                state.tainted = False
            if not state.tainted:
                state.last_safe = timestamp
        else:
            state.clean_count = 0
        if state.tainted:
            reasons.append("anchor_risk")

        if (not stale and accepted and not current_alarm and not state.tainted
                and ev["physics_gps_status"] == "accepted" and raw is not None
                and ev["physics_position_confidence"] in {"tracking", "provisional"}):
            if estimate is not None and sigma is not None and sigma <= 30:
                quality = "high" if status == "trusted" and sigma <= 10 and not provisional else "medium"
                if provisional or recovery == "reanchored":
                    quality = "low"
                return estimate, "physics_estimate", sigma, quality
            if estimate is None and status == "trusted" and not provisional and sigma is not None and sigma <= 30:
                reasons.append("raw_gps_selected")
                return raw, "raw_gps", None, "low"

        motion_clear = not (set(ev["physics_motion_warnings"]) & MOTION_WARNINGS)
        same_prior = not accepted and estimate == prediction
        if (not stale and prediction is not None and prediction_supported and motion_clear
                and recovery == "tracking" and sigma is not None and sigma <= 50
                and (same_prior and age is not None and age <= 30 or accepted and current_alarm)):
            reasons.append("prediction_selected")
            if accepted:
                reasons.append("prediction_uncertainty_unknown")
            return prediction, "motion_prediction", sigma if same_prior else None, "low"

        if sigma is None or sigma > 30:
            reasons.append("uncertainty_too_high")
        reasons.append("no_reliable_position")
        return None, "unavailable", None, "unavailable"

    def process(self, joined):
        physics, ml = joined.physics or {}, joined.ml or {}
        source = physics or ml
        event_id, vehicle, timestamp = source["eventId"], source["vehicleId"], source["timestamp"]
        ev = evidence(physics, ml)
        previous = self.vehicles.get(vehicle)
        older = previous is not None and timestamp <= previous.timestamp
        state = VehicleState() if older or previous is None else previous
        gap = timestamp - state.timestamp if state.timestamp is not None else None
        if gap is not None and gap > 45:
            state.smoothed, state.weak_count, state.last_alert = None, 0, None
        reasons = []
        if older:
            reasons.append("out_of_order")
        if joined.status != "matched":
            reasons.append({"timeout": "join_timeout", "capacity": "join_capacity"}.get(joined.status, joined.status))
        if joined.duplicate_conflict:
            reasons.append("duplicate_source_conflict")
        if not physics:
            reasons.append("missing_physics")
        if not ml:
            reasons.append("missing_ml")
        ready = ev["ml_model_ready"] is True and ev["ml_anomaly_score"] is not None
        if ml and not ready:
            reasons.append("ml_warmup")
        p_reasons, m_reasons = set(ev["physics_rejection_reasons"]), set(ev["ml_anomaly_reasons"])
        raw = position(physics.get("gps")) if ev["physics_gps_reported_available"] else None
        unavailable = (ev["physics_gps_reported_available"] is False or ev["physics_gps_status"] == "unavailable"
                       or "gps_unavailable" in m_reasons)
        invalid = (
            ev["physics_gps_reported_available"] is True and raw is None
            or "invalid_gps_measurement" in p_reasons or "invalid_gps" in m_reasons
        )
        if raw is not None and (unavailable or invalid):
            reasons.append("gps_evidence_conflict")
        accepted = ev["physics_gps_accepted"] is True and ev["physics_gps_status"] == "accepted"
        recovery = ev["physics_recovery_status"]
        age = ev["physics_time_since_last_accepted_gps_s"]
        stale = bool(ev["physics_estimate_stale"] or ev["physics_position_confidence"] == "stale"
                     or recovery in {"searching", "collecting"} or (age is not None and age > 45))
        provisional = ev["physics_position_confidence"] in {"provisional", "bootstrap_unverified"}
        if stale:
            reasons.append("estimate_stale")
        if provisional:
            reasons.append("provisional_anchor")
        pending = "reacquisition_pending" in p_reasons
        if pending:
            reasons.append("recovery_pending")
        p_score = ev["physics_anomaly_score"]
        hard = bool(p_reasons & HARD_REASONS or (
            not stale and "normalized_innovation" in p_reasons and p_reasons & RELATIVE_REASONS
        ))
        meaningful_reasons = p_reasons - QUIET_RECOVERY_REASONS
        if stale:
            meaningful_reasons -= {"position_residual", "normalized_innovation"}
        p_weak = bool(meaningful_reasons and (p_score or 0) >= 0.5 and not (hard or invalid or unavailable))
        ml_alert = ready and ev["ml_is_anomaly"] is True
        dual = ready and (ev["isolation_forest_score"] or 0) >= 0.90 and (ev["autoencoder_score"] or 0) >= 0.90
        m_weak = ready and not (invalid or unavailable) and ev["ml_anomaly_score"] >= 0.78 and (
            bool(m_reasons & DRIFT_REASONS)
            or ((ev["isolation_forest_score"] or 0) >= 0.86 and (ev["autoencoder_score"] or 0) >= 0.82)
        )
        if hard:
            reasons.append("physics_contradiction")
        elif p_weak and not invalid and not unavailable:
            reasons.append("physics_disagreement")
        if ml_alert and not unavailable:
            reasons.append("ml_alert")
        if dual:
            reasons.append("ml_submodel_agreement")
        state.weak_count = min(2, state.weak_count + 1) if p_weak or m_weak else 0
        joint = self.profile != "ml_led" and p_weak and (m_weak or dual)
        sustained = state.weak_count >= 2 and ((p_weak and ready) or m_weak)
        persistent = self.profile == "persistent" and sustained
        if joint:
            reasons.append("corroborated")
        if sustained:
            reasons.append("persistent_evidence")

        severe = hard or invalid or unavailable
        alarm = severe or ml_alert or joint or persistent
        if unavailable:
            status, instantaneous, trust = "unavailable", 1.0, 0.0
            reasons.append("gps_unavailable")
        elif invalid:
            status, instantaneous, trust = "untrusted", 1.0, 0.0
            reasons.append("invalid_gps")
        elif hard or (ml_alert and (p_weak or dual)):
            status, instantaneous, trust = "untrusted", 0.95, 0.05
        elif alarm:
            status, instantaneous, trust = "suspicious", 0.78 if ml_alert else 0.70, 0.22 if ml_alert else 0.30
        elif p_weak or m_weak:
            status, instantaneous, trust = ("suspicious", 0.64, 0.36) if sustained else ("suspicious", 0.54, 0.46)
        elif accepted and raw is not None and ready and not stale:
            instantaneous = max(0.05, 0.35 * ev["ml_anomaly_score"], 0.5 * (p_score or 0))
            status = "suspicious" if recovery == "reanchored" else "trusted"
            trust = min(1 - instantaneous, 0.65 if provisional else 0.95)
        else:
            status, instantaneous, trust = "unknown", None, None

        if alarm:
            state.last_alert = timestamp
        elif status == "trusted" and state.last_alert is not None and timestamp - state.last_alert <= 8:
            status, trust = "suspicious", min(trust, 0.55)
            reasons.append("recent_alert")
        if instantaneous is not None:
            # Smooth the displayed score. Safety decisions above always use current evidence.
            state.smoothed = instantaneous if state.smoothed is None else 0.6 * instantaneous + 0.4 * state.smoothed
        fused = None if instantaneous is None else max(instantaneous, state.smoothed)
        if severe:
            fused = instantaneous

        safe_update = accepted and ready and raw is not None and not (
            stale or alarm or p_weak or m_weak or recovery == "reanchored"
        )
        selected, position_source, sigma, confidence = self.select_position(
            ev, raw, accepted, safe_update, alarm, stale, state, timestamp, status, reasons,
        )
        if not older:
            state.timestamp = timestamp
            self.vehicles[vehicle] = state
            self.vehicles.move_to_end(vehicle)
            if len(self.vehicles) > self.max_vehicles:
                self.vehicles.popitem(last=False)
        reported = None
        if ev["physics_gps_reported_available"] is not None or unavailable or invalid:
            reported = {**(raw or {"lat": None, "lon": None}), "available": raw is not None and not (unavailable or invalid)}
        return {
            "eventId": event_id, "vehicleId": vehicle, "timestamp": timestamp,
            "gps_position": reported, "selected_position": selected, "position_source": position_source,
            "position_uncertainty_m": sigma, "localization_confidence": confidence,
            "gps_trust_score": trust, "fused_anomaly_score": fused, "integrity_status": status,
            "is_anomaly": bool(alarm),
            "fusion_mode": "combined" if physics and ml else "physics_only" if physics else "ml_only",
            "join_status": joined.status, "join_wait_ms": round(joined.wait_ms, 3),
            "evidence": ev, "reasons": [{"code": code, "message": MESSAGES[code]} for code in reasons],
        }
