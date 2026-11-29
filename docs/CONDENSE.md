# Condense configuration

Condense hosts the native Telematics Simulator, manages Kafka, builds and publishes the custom applications, and runs deployed connectors and transforms. Its Pipeline Canvas maps each running component’s input and output topics. Use the workspace’s pipeline and component views to monitor status and inspect logs. See the [Condense pipeline documentation](https://docs.zeliot.in/condense/condense-app-getting-started/pipelines) and the project's [deployment guide](DEPLOYMENT.md).

## Topics and consumer groups

| Topic | Schema | Publisher | Consumers |
| --- | --- | --- | --- |
| `r3ge_vehicle_telematics` | [Native telemetry](../vehicle-telemetry.schema.json) | Native Telematics Simulator | Enrichment `r3ge_enrichment`, optional collector `r3ge_collector` |
| `r3ge_enriched_telemetry` | [Enriched observations](../enriched-telemetry.schema.json) | Enrichment | Physics `r3ge_physics`, ML `r3ge_ml` |
| `r3ge_ground_truth` | [Simulation truth and labels](../ground-truth.schema.json) | Enrichment | Read-only evaluation and opt-in dashboard simulation evaluation only |
| `r3ge_physics_results` | [Physics result](../physics-result.schema.json) | Physics | Fusion `r3ge_fusion` |
| `r3ge_ml_results` | [ML result](../ml-result.schema.json) | ML | Fusion `r3ge_fusion` |
| `r3ge_fusion_results` | [Fusion result](../fusion-result.schema.json) | Fusion | Dashboard `r3ge_dashboard` |

The browser never receives Kafka credentials. The dashboard group is configurable. Give an independent local viewer its own group ID to avoid sharing partitions with a deployed viewer. Evaluation capture uses an independent group, explicit partition assignment and disabled offset commits. See the [final report](../evaluation/REPORT.md) for retention and capture semantics.

## Runtime environment

Start from [the root environment template](../.env.example). For local runs use the ignored root `.env`; deployed applications receive values through Condense runtime configuration. Set credentials as secrets. Grant each service read access to its input and group and write access only to its declared output topics, with idempotent producer permission where needed. The pipeline uses `SASL_PLAINTEXT` with `SCRAM-SHA-512`; match the listener in your own workspace. The optional collector defaults to `SASL_SSL` when the protocol is unset.

| Variable | Use |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Required comma-separated workspace broker endpoints |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Required SASL credentials, provided at runtime |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM` | Match the listener and authentication mechanism |
| `KAFKA_SSL_CA_LOCATION` | Optional readable CA bundle path for services using a TLS listener |
| `KAFKA_RAW_TOPIC`, `KAFKA_ENRICHED_TOPIC`, `KAFKA_GROUND_TRUTH_TOPIC` | Override the source and simulation topics in the table |
| `KAFKA_PHYSICS_RESULTS_TOPIC`, `KAFKA_ML_RESULTS_TOPIC`, `KAFKA_FUSION_RESULTS_TOPIC` | Override result topics |
| `KAFKA_COLLECTOR_GROUP`, `KAFKA_ENRICHMENT_GROUP`, `KAFKA_PHYSICS_GROUP`, `KAFKA_ML_GROUP`, `KAFKA_FUSION_GROUP`, `KAFKA_DASHBOARD_GROUP` | Override the group IDs in the table |
| `DASHBOARD_EVALUATION` | Defaults to false. Enable simulation truth consumption and the evaluation API with `true`. |
| `DASHBOARD_STALE_SECONDS` | Defaults to 30 seconds. Applies to the live stream only. |

### Enrichment settings

| Setting | Default and purpose |
| --- | --- |
| `ENRICHMENT_SEED` | `42`. Reproducible given the same settings and per-vehicle trigger history. |
| `ENRICHMENT_START_POSITIONS` | JSON `[lat, lon]` array. Default starts are near Bengaluru. |
| `ENRICHMENT_MAX_EVENT_AGE_S` | `0` disables the past age check so a new group can process retained history. |
| `ENRICHMENT_MAX_FUTURE_S` | `300` seconds of allowed future clock skew. |
| `ENRICHMENT_MAX_GAP_S` | `120` seconds of normal motion before braking on a long gap. |
| `ENRICHMENT_SENSOR_NOISE` | JSON object overriding individual standard deviations. See the template for names and units. |
| `ENRICHMENT_ANOMALIES` | JSON object replacing the default fault scenarios. Use `{}` to disable faults. |
| `ENRICHMENT_ANOMALY_COOLDOWN_S` | `15` seconds after the first healthy event following a fault. |

### Physics and Fusion settings

`PHYSICS_SETTINGS` accepts a JSON object of optional estimator overrides.

| Settings | Defaults |
| --- | --- |
| Position noise | `gps_sigma_m=3`, `initial_sigma_m=10`, `process_sigma_m_per_sqrt_s=0.8` |
| Motion noise | `wheel_sigma_mps=0.35`, `heading_sigma_deg=3`, `interpolation_sigma_mps2=0.25`, `missing_motion_sigma_mps=1.5`, `gap_sigma_mps=3` |
| Motion limits | `max_gap_s=20`, `max_prediction_s=35`, `max_speed_mps=55`, `stationary_speed_mps=0.35` |
| GPS integrity | `innovation_limit=4`, `max_residual_m=35`, `reacquire_max_residual_m=90` (legacy setting name for the sparse tracking ceiling), `wheel_disagreement_mps=4`, `freeze_tolerance_m=0.25`, `freeze_travel_m=4`, `drift_window_s=25`, `drift_limit_m=22` |
| Recovery triggers | `reacquire_after_s=12` after a GPS interruption, `stale_after_s=30`, `recovery_uncertainty_m=100`, `recovery_rejections=3` |
| Recovery validation | `reacquire_fixes=3`, `recovery_duration_s=8`, `recovery_travel_m=20`, `recovery_max_link_s=15`, `recovery_motion_error_m=12`, `recovery_jump_m=60`, `recovery_initial_sigma_m=15` |
| Stationary recovery | `recovery_stationary_speed_mps=0.75`, `recovery_stationary_fixes=5`, `recovery_stationary_duration_s=16` |

Fusion defaults to `FUSION_JOIN_TIMEOUT_S=2`, `FUSION_MAX_PENDING=1024` events and `FUSION_MAX_INFLIGHT=4096` receipts. The ML transform loads its committed model artifact and thresholds at runtime. See [architecture](ARCHITECTURE.md) for each service’s semantics and limitations.
