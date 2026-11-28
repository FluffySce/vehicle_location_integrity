"""Load fitted preprocessing, anomaly models and fixed score calibration."""

from pathlib import Path

import joblib
import numpy as np
import sklearn

from services.ml.features import FEATURES, FEATURE_VERSION, FeatureExtractor


DEFAULT_ARTIFACT = Path(__file__).resolve().parent / "artifacts" / "models.joblib"
DEVIATIONS = {
    "wheel_speed_error_mps": "wheel_speed_disagreement",
    "heading_error_rad": "heading_disagreement",
    "acceleration_error_mps2": "acceleration_disagreement",
    "gps_acceleration_error_mps2": "gps_acceleration_disagreement",
    "yaw_error_radps": "yaw_disagreement",
    "gps_turn_error_rad": "gps_turn_disagreement",
    "step_residual_sigma": "gps_displacement_residual",
    "short_residual_sigma": "short_motion_residual",
    "rolling_residual_sigma": "rolling_motion_residual",
    "rolling_speed_error_mps": "rolling_speed_disagreement",
    "repeat_while_moving": "gps_repeats_while_moving",
    "multiscale_residual_sigma": "multiscale_motion_residual",
    "coherent_drift_sigma": "persistent_directional_disagreement",
    "lateral_residual_sigma": "lateral_motion_disagreement",
    "low_motion_residual_sigma": "gps_motion_at_low_wheel_speed",
}


def transformed(values):
    return np.log1p(np.asarray(values, dtype=np.float64))


def fit_preprocessing(values):
    logs = transformed(values)
    supported = np.any(np.isfinite(logs), axis=0)
    center, scale = np.zeros(logs.shape[1]), np.ones(logs.shape[1])
    center[supported] = np.nanmedian(logs[:, supported], axis=0)
    q25, q75 = np.nanquantile(logs[:, supported], (0.25, 0.75), axis=0)
    scale[supported] = np.maximum(q75 - q25, 0.12)
    return {"center": center, "scale": scale, "clip": 8.0}


def preprocess(values, parameters):
    logs = transformed(values)
    centered = np.where(np.isfinite(logs), logs - parameters["center"], 0.0)
    return np.clip(centered / parameters["scale"], -parameters["clip"], parameters["clip"])


def raw_scores(bundle, matrix):
    samples = preprocess(matrix, bundle["preprocessing"])
    reconstruction = bundle["autoencoder"].predict(samples)
    return (
        -bundle["forest"].score_samples(samples[:, bundle["forest_columns"]]),
        np.average(np.square(samples - reconstruction), weights=bundle["reconstruction_weights"], axis=1),
    )


def normalize(values, reference):
    """Right-continuous empirical CDF over frozen validation-normal scores."""
    return np.searchsorted(reference, values, side="right") / len(reference)


def combine(forest, autoencoder, unavailable, autoencoder_weight):
    # A high score from one detector can survive disagreement from the other.
    return np.where(unavailable, 1.0, np.maximum(forest, autoencoder_weight * autoencoder))


def calibrated_scores(bundle, matrix, unavailable):
    forest_raw, autoencoder_raw = raw_scores(bundle, matrix)
    forest = normalize(forest_raw, bundle["forest_reference"])
    autoencoder = normalize(autoencoder_raw, bundle["autoencoder_reference"])
    combined = combine(forest, autoencoder, unavailable, bundle["autoencoder_weight"])
    return forest, autoencoder, combined


def load_artifact(path=DEFAULT_ARTIFACT):
    # Joblib artifacts are executable data. Load only the trusted, repository-trained bundle.
    bundle = joblib.load(path)
    if (
        not isinstance(bundle, dict) or bundle.get("feature_version") != FEATURE_VERSION
        or tuple(bundle.get("features", ())) != FEATURES
        or bundle.get("sklearn_version") != sklearn.__version__
        or bundle.get("numpy_version") != np.__version__
    ):
        raise ValueError("ML artifact is incompatible with this feature contract or dependency version")
    config = bundle["preprocessing"]
    if (
        any(value.shape != (len(FEATURES),) or not np.isfinite(value).all() for value in (config["center"], config["scale"]))
        or np.any(config["scale"] <= 0)
        or not 0 < config["clip"] <= 100
        or not 0 < bundle["autoencoder_weight"] <= 1
        or any(not 0 < value <= 1 for value in bundle["thresholds"].values())
    ):
        raise ValueError("Invalid ML preprocessing or model thresholds")
    for key in ("forest_reference", "autoencoder_reference"):
        reference = bundle[key]
        if not len(reference) or not np.isfinite(reference).all() or np.any(reference[1:] < reference[:-1]):
            raise ValueError("Invalid ML score calibration")
    return bundle


class Inference:
    def __init__(self, bundle):
        self.bundle = bundle
        self.features = FeatureExtractor()

    def process(self, observation):
        extracted = self.features.process(observation)
        if extracted is None:
            return None
        reasons = list(extracted.reasons)
        forest = autoencoder = combined = None
        is_anomaly = False
        if extracted.values is not None:
            scores = calibrated_scores(self.bundle, [extracted.values], [extracted.gps_unavailable])
            forest, autoencoder, combined = (float(score[0]) for score in scores)
            is_anomaly = combined >= self.bundle["thresholds"]["combined"]
            if is_anomaly:
                deviations = []
                for name, reason in DEVIATIONS.items():
                    index = FEATURES.index(name)
                    value = extracted.values[index]
                    threshold = self.bundle["deviation_thresholds"][index]
                    if value is not None and value > threshold:
                        deviations.append((value / max(0.1, threshold), reason))
                reasons.extend(reason for _, reason in sorted(deviations, reverse=True)[:3])
                if not reasons:
                    reasons.append("unusual_feature_pattern")
        return {
            "eventId": observation.event_id,
            "vehicleId": observation.vehicle_id,
            "timestamp": observation.timestamp,
            "isolation_forest_score": forest,
            "autoencoder_score": autoencoder,
            "anomaly_score": combined,
            "is_anomaly": is_anomaly,
            "model_ready": extracted.values is not None,
            "anomaly_reasons": reasons,
        }
