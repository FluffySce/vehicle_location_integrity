# Vehicle Localization

The telemetry collector reads the simulator's Kafka stream and stores the original JSON in SQLite. The shared [telemetry schema](vehicle-telemetry.schema.json) describes the simulator payload.

## Collector configuration

The collector loads the repository-root `.env` for local runs. Runtime environment variables take precedence. Use [.env.example](.env.example) as a template for local configuration.

| Variable | Value for Condense |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Required. Workspace Kafka bootstrap hosts and ports, comma-separated. |
| `KAFKA_USERNAME` | Required for SASL. Kafka user with read access to the topic and permission to use the collector group. |
| `KAFKA_PASSWORD` | Required for SASL. Set the Kafka password as a masked runtime secret. |
| `KAFKA_COLLECTOR_GROUP` | Required. Set to `r3ge_collector`. |
| `KAFKA_RAW_TOPIC` | Optional. Defaults to `r3ge_vehicle_telematics`. |
| `KAFKA_SECURITY_PROTOCOL` | Optional. Defaults to `SASL_SSL`. Match the workspace's Kafka listener. |
| `KAFKA_SASL_MECHANISM` | Optional. Defaults to `SCRAM-SHA-512`. Match the workspace's Kafka listener. |
| `KAFKA_SSL_CA_LOCATION` | Optional. Set only when the broker needs a private CA. The value is a readable CA bundle path inside the runtime container. |

## Deploy on Condense

1. In **Applications**, select **Create Application**. Connect the GitHub repository and choose `deploy/collector`. Use **Vehicle Telemetry Collector** as the application name, **Output Connector** (`OUTPUT_CONNECTOR`) as the publication type, and `v1.0` as the version.
2. Open the application and select **Build Application**. Use the root Dockerfile with image name `telemetry-collector` and tag `v1.0`.
3. Select **Publish Application** and confirm **Output Connector** and `v1.0`.
4. Go to **Connectors**, select **Custom**, and choose the published Output Connector at `v1.0`. Set the runtime environment variables above. If the deployment form has an input topic field, select `r3ge_vehicle_telematics` there as well. Deploy one instance.
5. Check the connector logs for `Stored r3ge_vehicle_telematics partition … offset …` to confirm successful SQLite persistence and Kafka offset commits.

[Condense Applications](https://docs.zeliot.in/condense/condense-app-getting-started/applications) · [Condense Connectors](https://docs.zeliot.in/condense/condense-app-getting-started/connectors)

## SQLite storage and offsets

The database is `data/telemetry.db` locally and `/app/data/telemetry.db` in the container. Each row stores the original JSON and its Kafka topic, partition, and offset. The collector commits Kafka offsets after a successful SQLite transaction. Replaying an offset against the same database preserves a single row for that position. A new consumer group starts from the earliest retained offset.

Container-local SQLite can be lost when Condense replaces or redeploys the container. Kafka group offsets can survive this loss, so the same group can resume after records that are missing from the replacement database. Use a single collector instance and, if the workspace supports persistent mounts, use a writable volume at `/app/data` for UID/GID `10001:10001`. Confirm storage support before relying on this deployment for durable history.

Invalid JSON or a failed SQLite write stops the collector at the affected record and leaves its Kafka offset uncommitted.

## Synthetic telemetry enrichment

The Phase 3 transform uses the source `vehicleId` and event timestamp to drive independent simulated vehicles. All output is marked `synthetic: true`. The coordinates and measurements describe synthetic vehicles and do not reconstruct real vehicle locations. The transform ignores the native simulator's coordinates, speed, RPM, and ignition. Both outputs carry the source topic, partition, and offset. Their shared `eventId` is `topic:partition:offset`, and both Kafka record keys are `vehicleId`.

| Topic | Content |
| --- | --- |
| `r3ge_vehicle_telematics` | Input triggers with a nonblank string vehicle ID and a positive integer Unix timestamp in seconds. |
| `r3ge_enriched_telemetry` | Simulated GPS and noisy wheel speed, heading, longitudinal acceleration, and gyroscope yaw rate. See [enriched schema](enriched-telemetry.schema.json). |
| `r3ge_ground_truth` | True synthetic position, speed, heading, acceleration, yaw rate, and GPS fault label. See [ground-truth schema](ground-truth.schema.json). |

The simulation uses one-second kinematic steps with seeded driving commands, including braking, stops, and turns. Default limits for truth are 30 m/s speed, 2.5 m/s² acceleration, 4 m/s² braking, 0.25 rad/s yaw rate, and 2.5 m/s² lateral acceleration. GPS noise is applied in local north/east meters, and the motion sensors have independent Gaussian measurement noise. Output headings use degrees clockwise from north. Positive yaw increases the heading. The simulation has no road network, routing, or vehicle dynamics model.

Each vehicle accepts strictly increasing timestamps. Invalid, duplicate, regressing, and age-window-rejected triggers are logged and committed without producing either output. After a long gap, the simulation runs normal motion for up to the configured gap limit, brakes for as long as time permits, and remains parked for the remainder. Vehicle state lives in memory. Run one replica to keep each vehicle's input history in one process. A restart begins each vehicle at its seeded starting position when its next trigger arrives, so replay from a different starting offset can change values while preserving event IDs.

### Runtime variables

`.env.example` lists all settings. The service reads the repository-root `.env` for local use and gives runtime environment variables precedence. Condense needs a Kafka principal with read access to the input topic and consumer group, write access to both output topics, and permission to use an idempotent producer. Create or verify both output topics before deployment.

| Variable | Default or required value |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Required. Kafka broker endpoints, comma-separated. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Required. Set the workspace credentials as runtime secrets. |
| `KAFKA_RAW_TOPIC` | `r3ge_vehicle_telematics` |
| `KAFKA_ENRICHED_TOPIC` | `r3ge_enriched_telemetry` |
| `KAFKA_GROUND_TRUTH_TOPIC` | `r3ge_ground_truth` |
| `KAFKA_ENRICHMENT_GROUP` | `r3ge_enrichment` |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM` | `SASL_PLAINTEXT`, `SCRAM-SHA-512` |
| `KAFKA_SSL_CA_LOCATION` | Optional private CA bundle path inside the container for a TLS listener. |
| `ENRICHMENT_SEED` | `42`. Same seed, settings, and per-vehicle trigger history reproduce the same data. |
| `ENRICHMENT_START_POSITIONS` | JSON array of `[lat, lon]` points. Defaults to three positions near Bengaluru. |
| `ENRICHMENT_MAX_EVENT_AGE_S` | `0` disables past wall-clock age checks so a new group can process retained history. Set a positive value to discard late arrivals. |
| `ENRICHMENT_MAX_FUTURE_S` | `300` seconds of allowed future clock skew. |
| `ENRICHMENT_MAX_GAP_S` | `120` seconds of normal motion before braking on a long gap. |
| `ENRICHMENT_SENSOR_NOISE` | JSON object overriding individual standard deviations. See `.env.example` for names and units. |
| `ENRICHMENT_ANOMALIES` | JSON object replacing the default scenarios. Use `{}` to disable all faults. |
| `ENRICHMENT_ANOMALY_COOLDOWN_S` | `15` seconds after the first healthy event following a fault. |

GPS faults start only on eligible events, after the first healthy fix and outside any active fault or cooldown. Each configured type has a probability per eligible event and a duration in event-time seconds. Probabilities must total at most 1. Spoofing adds a fixed abrupt bias, drift ramps a bias over the configured duration, and excessive noise adds Gaussian GPS error. Their severity is configured in meters. Dropout makes both coordinates null. Freeze reuses the last healthy fix while the simulated vehicle continues its normal motion. Duration controls dropout and freeze. The truth stream reports null severity for dropout and the measured stale-fix error for freeze. GPS fault settings never affect simulated motion or the independent motion sensors.

The transform synchronously commits accepted input offsets only after both Kafka delivery callbacks report success. A delivery or commit failure stops processing so a later offset cannot skip the failed event. The topics are published separately, so a partial publish or failed commit can leave duplicates or a temporarily unpaired record. Deduplicate by `eventId` within each topic. A full replay from the same starting offsets and with the same settings is needed to reproduce payload values after a restart.

### Condense deployment and offline tests

1. In **Applications**, import the GitHub repository using `deploy/enrichment`. Name the application **Telemetry Enrichment**, select **Transform** (`TRANSFORM`), and use version `v1.0`.
2. Build the root Dockerfile as `telemetry-enrichment:v1.0` and publish the application as a custom transform.
3. Add the published transform to the pipeline, set the runtime variables above, and deploy one replica. Route normal consumers to the enriched topic and reserve the ground-truth topic for evaluation.

The offline test suite uses fake Kafka clients and a JSON Schema validator. It opens no Kafka connections. Install the runtime dependencies from the shared root requirements file and add `fastjsonschema` for local tests.

```sh
python -m pip install -r requirements.txt fastjsonschema
python -m unittest discover -s tests -v
```

## Physics localization

The Phase 4 transform consumes enriched sensor observations and publishes to `r3ge_physics_results` with `vehicleId` as the Kafka key and the original `eventId` for downstream deduplication. Its inputs are reported GPS, wheel speed, compass heading, longitudinal acceleration, and gyro yaw rate. Ground truth and anomaly labels are used only by the offline evaluator. See the [physics result schema](physics-result.schema.json).

The estimator advances separately for each vehicle in event time. It averages the starting and ending wheel speeds over an interval, uses acceleration only to estimate a missing ending speed, and applies a small stationary deadband. The gyro propagates heading from the previous estimate. When the compass is also available, its absolute heading dominates, with less gyro weight over longer intervals because enrichment reports the instantaneous endpoint yaw rate. The model uses the midpoint bearing and a constant-turn chord approximation to move along a spherical geodesic. With sparse sampling, motion changes within the interval are uncertain because the inputs describe only its endpoints.

The position filter uses a scalar covariance `P` for isotropic horizontal uncertainty. It inflates `P` for elapsed time, wheel and heading noise, uncertain interpolation, missing motion, and gaps. For an approved tracking fix it moves by `K = P / (P + R)` times the position innovation, with `R = gps_sigma_m²`, and reduces the covariance to `(1 - K)P`. The output uncertainty is `sqrt(P)` per horizontal axis. Gaps over 20 seconds are flagged and inflate uncertainty. Endpoint integration continues through 35 seconds by default. For longer gaps, prediction extrapolates from the previous observed motion for at most 20 seconds and breaks the continuity needed for motion validation.

During tracking, GPS gates check absolute residual, standardized innovation `residual / sqrt(P + R)`, implied speed, disagreement against the wheel-derived chord, repeated coordinates during supported motion, and a rolling motion-only displacement window. The reported wheel-speed disagreement compares GPS chord speed with mean wheel speed since the reference fix, or since the previous candidate during recovery. The gate accounts for turning by comparing the two chords and allows more interpolation error on sparse samples. The first usable fix seeds the position with status `bootstrap_unverified`. Without a usable fix, a new vehicle reports a null position.

In v1.1, repeated rejections, uncertainty growth, or an aging GPS anchor move the filter into recovery. A candidate track can accumulate even when it is far from the stale prior. GPS displacement must agree with the wheel and heading/gyro-derived motion on consecutive links and across the entire candidate window. Moving recovery requires at least three fixes across eight seconds and 20 meters of supported travel. Stationary recovery requires a cluster of at least five fixes across 16 seconds and uses its centroid. A large discontinuity observed directly after an accepted fix puts that offset track on hold while motion supports its continuity. If continuity is lost, a coherent sustained offset can be indistinguishable from legitimate recovery using motion sensors alone.

The output exposes `recovery_status`, `recovery_candidate_count`, `estimate_stale`, and `position_confidence`. A re-anchor uses the candidate position, resets the uncertainty to at least 15 m, and reports `position_confidence: "provisional"`. The provisional label persists through later tracking fixes. `gps_accepted` means the service used the fix for localization, including a provisional re-anchor.

The anomaly score is a heuristic on `[0, 1]`. It starts from half the largest normalized gate ratio, is at least 0.5 for a rejected fix, and reaches 1 for unavailable or invalid GPS or a sufficiently large inconsistency. A bootstrap fix has score 0 because no independent residual is available. The score expresses observed inconsistency or loss of availability. A residual alone cannot identify spoofing or another cause.

### Physics runtime settings

| Variable | Default or required value |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Required. Workspace Kafka broker endpoints. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Required. Kafka credentials as runtime secrets. |
| `KAFKA_ENRICHED_TOPIC` | `r3ge_enriched_telemetry` |
| `KAFKA_PHYSICS_RESULTS_TOPIC` | `r3ge_physics_results` |
| `KAFKA_PHYSICS_GROUP` | `r3ge_physics` |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM` | `SASL_PLAINTEXT`, `SCRAM-SHA-512` |
| `KAFKA_SSL_CA_LOCATION` | Optional private CA path if using a TLS listener. |
| `PHYSICS_SETTINGS` | Optional JSON object overriding individual estimator settings. |

| Settings | Defaults |
| --- | --- |
| Position noise | `gps_sigma_m=3`, `initial_sigma_m=10`, `process_sigma_m_per_sqrt_s=0.8` |
| Motion noise | `wheel_sigma_mps=0.35`, `heading_sigma_deg=3`, `interpolation_sigma_mps2=0.25`, `missing_motion_sigma_mps=1.5`, `gap_sigma_mps=3` |
| Motion limits | `max_gap_s=20`, `max_prediction_s=35`, `max_speed_mps=55`, `stationary_speed_mps=0.35` |
| GPS integrity | `innovation_limit=4`, `max_residual_m=35`, `reacquire_max_residual_m=90` (legacy setting name for the sparse tracking ceiling), `wheel_disagreement_mps=4`, `freeze_tolerance_m=0.25`, `freeze_travel_m=4`, `drift_window_s=25`, `drift_limit_m=22` |
| Recovery triggers | `reacquire_after_s=12` after a GPS interruption, `stale_after_s=30`, `recovery_uncertainty_m=100`, `recovery_rejections=3` |
| Recovery validation | `reacquire_fixes=3`, `recovery_duration_s=8`, `recovery_travel_m=20`, `recovery_max_link_s=15`, `recovery_motion_error_m=12`, `recovery_jump_m=60`, `recovery_initial_sigma_m=15` |
| Stationary recovery | `recovery_stationary_speed_mps=0.75`, `recovery_stationary_fixes=5`, `recovery_stationary_duration_s=16` |

Duplicate and regressing events are discarded. Missing individual measurements still produce results with warnings. Invalid event identities are logged and discarded. Valid results are published and acknowledged before the source offset is committed. A publish or commit failure stops consumption. A retry may publish the same `eventId` again. Estimator state is held in memory and resets on restart. Use one replica so each vehicle's history stays in one process. A biased initial fix or sufficiently gradual drift can evade these checks, and dead reckoning can drift without an accepted absolute fix.

### Deploy physics on Condense

1. Verify the input and output topics. Grant the transform's Kafka principal read access to the enriched topic and group, write access to the physics results topic, and permission for idempotent production. Keep ground-truth topic access reserved for evaluation.
2. In the existing **Physics Localization Engine** application, select `deploy/physics` as the source for a new **Transform** (`TRANSFORM`) version, `v1.1`.
3. Build and publish `physics-localization:v1.1`, then select that version for the deployed transform with the runtime variables above.

Run the offline suite as described above. To reproduce the localization error comparison and a sample rejected result, use the seeded Phase 3 trajectories without connecting to Kafka.

```sh
PYTHONPATH=. python tests/evaluate_physics.py --example
PYTHONPATH=. python tests/evaluate_physics_recovery.py
```

The recovery evaluator compares the same events against the committed v1.0 engine. An optional `--capture DIRECTORY` replays a saved enriched and ground-truth JSONL capture from a cold start. Ground truth is used to score the outputs.

## ML anomaly detection

The Phase 5 transform consumes enriched GPS and motion observations and publishes [ML results](ml-result.schema.json) keyed by `vehicleId`. It shares the input `eventId` with the physics transform. ML inference subscribes only to enriched telemetry. Ground truth is used offline for evaluation and threshold calibration, and physics results are used only for comparison.

Features use per-vehicle causal windows of up to 32 seconds. They include GPS displacement and speed, wheel-speed and heading disagreement, acceleration and yaw consistency, repeated GPS while wheels indicate movement, and GPS availability. Short and long displacement comparisons measure sustained directional disagreement and GPS motion at low wheel speed. The path approximation uses wheel-speed endpoints with a bounded acceleration correction, and measured heading with short-interval gyro support. GPS gaps clear the displacement window. The first two events for a vehicle, or after a sampling gap over 35 seconds, have nullable scores and `model_ready: false`. Duplicate and regressing events are skipped.

The artifact contains an 80-tree Isolation Forest over GPS disagreement features and a reconstruction autoencoder with topology **23 → 18 → 5 → 18 → 23**. Both fit only normal synthetic windows. Preprocessing uses `log1p`, training medians for missing values, a robust interquartile scale, and clipping. The autoencoder weights reconstruction errors on persistent-motion features more heavily. Both scores map to empirical percentiles of frozen validation-normal scores. The combined score takes the maximum of the forest score and an attenuated autoencoder score. A reported GPS dropout sets the combined score to 1 after warm-up. The attenuation and decision thresholds are selected on a labeled synthetic validation split with a 10% normal false-positive budget and extra weight on drift recall. These scores are heuristic indicators. Feature reasons report prominent measured deviations.

Training, calibration, and test data use distinct vehicle IDs, seeds, and time ranges. New per-vehicle feature histories are built for every split. The live holdout uses a recent read-only capture inside Kafka's 30-minute retention window. It is joined by `eventId` for scoring, with neither data nor labels used to fit the artifact or set its thresholds. Published live telemetry describes simulated vehicles. Drift that develops slowly, sparse turns, subtle spoofing after a gap, and measurement jitter can evade detection or produce false positives.

### ML runtime and deployment

| Environment variable | Default or required value |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Required. Condense broker endpoints. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Required. Workspace Kafka credentials as runtime secrets. |
| `KAFKA_ENRICHED_TOPIC` | `r3ge_enriched_telemetry` |
| `KAFKA_ML_RESULTS_TOPIC` | `r3ge_ml_results` |
| `KAFKA_ML_GROUP` | `r3ge_ml` |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM` | `SASL_PLAINTEXT`, `SCRAM-SHA-512` |
| `KAFKA_SSL_CA_LOCATION` | Optional CA bundle path when using a TLS listener. |

1. Verify the enriched input and ML output topics. Grant the Kafka principal read access to the enriched topic and ML group, and write access to the ML output topic with idempotent production.
2. Create **ML Anomaly Detection** from branch `deploy/ml` as a **Transform** (`TRANSFORM`), version `v1.0`. Build and publish `ml-anomaly-detection:v1.0`, then add the transform with the runtime variables above.
3. Run one replica for continuous per-vehicle feature histories. Runtime loads the trusted repository artifact with the pinned dependencies. Feature histories warm up again after a restart. A result is written and acknowledged before committing the input offset, so consumers can deduplicate a retry by `eventId`.

Train or evaluate locally with Python 3.12. The optional capture directory accepts local `r3ge_enriched_telemetry.jsonl` and `r3ge_ground_truth.jsonl` files, and optionally `r3ge_physics_results.jsonl`. Each JSONL record wraps the input object in a `payload` field. These commands run offline.

```sh
python -m pip install -r requirements.txt fastjsonschema
python -m services.ml.train
python -m services.ml.train --capture /path/to/local/snapshot
python -m unittest discover -s tests -v
```

## Evidence fusion and trust scoring

The Phase 6 transform reads physics and ML results and emits one [fusion result](fusion-result.schema.json) keyed by `vehicleId`. It joins on `eventId` and checks both vehicle ID and event timestamp. It copies the engine scores, statuses, positions, uncertainty, and reason codes into dashboard-ready evidence. Ground truth is reserved for offline evaluation.

### Join, offsets, and replay

The join accepts either arrival order. Its default 2-second timeout starts on local monotonic time at the first receipt. A missing counterpart, identity conflict, or capacity eviction produces a degraded result that explains why. A single replica bounds the pending join to 1,024 events, the uncommitted receipt ledger to 4,096 records, and the per-vehicle state cache to 4,096 vehicles by default. An acknowledged ID remains in a bounded recent cache, so late counterparts and duplicates are skipped while it is retained. Conflicting same-source duplicates keep the first payload and report the conflict.

A matched or degraded output must be acknowledged before its input receipts become eligible for commit. Kafka commits advance through the resolved prefix of each partition. For example, publishing offset 11's joined result cannot advance past offset 10 while 10's counterpart is pending. Invalid JSON or event identities are explicitly logged and discarded. A broker error, failed output acknowledgment, failed commit, or partition ownership change stops processing. Graceful shutdown closes without committing unresolved buffered events.

Delivery is at least once. A restart, partial offset commit, fresh offset replay, or evicted deduplication ID can yield repeat output with the same `eventId`, potentially with different evidence availability. Consumers can deduplicate by `eventId` and prefer a combined result when both variants exist. An older result is still published for its event ID, with an `out_of_order` reason, and its assessment cannot modify the newer vehicle's fusion history. Consumers displaying latest vehicle state should compare event timestamps. Join expiry measures local processing time and can be delayed by a blocked Kafka publish or commit.

### Integrity and localization

The calibration replay compared three rule sets and a naïve union baseline. The default ML-led rule alerts on a ready ML decision, a strong independent physical contradiction, or an actual missing/invalid GPS observation. Speed impossibility, freeze during motion, an observed jump, or corroborating innovation and motion residuals are strong physics evidence. A quiet reacquisition is unknown. Weak disagreements increase displayed suspicion when repeated. An eight-second hysteresis window holds a cautious integrity classification after an alert without counting each subsequent healthy fix as a new anomaly. Both trust and displayed anomaly scores are heuristic indicators.

Integrity states are `trusted` for a currently supported GPS fix, `suspicious` for weak, isolated, or recently observed evidence, `untrusted` for strong conflicts or invalid fixes, `unavailable` for explicit GPS loss, and `unknown` when evidence is insufficient. Modes `combined`, `physics_only`, and `ml_only` identify which streams arrived. A received ML warm-up result preserves the combined mode while withholding the ML vote.

Fresh accepted physics estimates can be selected within a 30 m uncertainty ceiling. Provisional anchors have low confidence. A raw fix can be selected when both engines support it and the physics coordinates are unusable. Motion fallback requires a recent corroborated anchor and a fresh prediction. If a suspicious GPS fix was already used by physics, the engine lowers trust in that anchor until three clean, corroborated fixes arrive. When the current GPS-corrected estimate supplied the only uncertainty value, a selected prior prediction carries null uncertainty. Stale, poorly supported, or high-uncertainty positions can be withheld. ML-only results carry no selected position.

### Fusion runtime and deployment

| Variable | Default or required value |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Required. Condense Kafka broker endpoints. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Required. Workspace runtime credentials. |
| `KAFKA_PHYSICS_RESULTS_TOPIC` | `r3ge_physics_results` |
| `KAFKA_ML_RESULTS_TOPIC` | `r3ge_ml_results` |
| `KAFKA_FUSION_RESULTS_TOPIC` | `r3ge_fusion_results` |
| `KAFKA_FUSION_GROUP` | `r3ge_fusion` |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM` | `SASL_PLAINTEXT`, `SCRAM-SHA-512` |
| `KAFKA_SSL_CA_LOCATION` | Optional CA path for a TLS listener. |
| `FUSION_JOIN_TIMEOUT_S` | `2` seconds |
| `FUSION_MAX_PENDING`, `FUSION_MAX_INFLIGHT` | `1024` events and `4096` receipts at default settings |

1. Verify the fusion output topic and grant the Kafka principal read access to both inputs and the group, plus idempotent write access to the output.
2. Import `deploy/fusion` as **Evidence Fusion Engine**, type **Transform** (`TRANSFORM`), version `v1.0`. Build `evidence-fusion:v1.0` and publish it.
3. Add the transform with one replica and the runtime settings above.

Evaluate offline with `PYTHONPATH=. python tests/evaluate_fusion.py`. Add `--capture DIRECTORY` to replay saved enriched, ground-truth, physics, and ML JSONL files named after their Kafka topics. Each record contains `payload` and `broker_time_ms`. Calibration uses separate synthetic vehicles and seeds. The held-out data report position coverage alongside errors so a lower selected-position RMSE cannot hide unavailable positions.

## Live dashboard

R3GE Integrity provides a live fleet view, vehicle evidence and trajectories, and an optional simulation-only ground-truth evaluation. State stays in bounded memory and starts empty after restart. The operational view consumes only fusion results. Evaluation can additionally consume ground truth and joins events by eventId, vehicle ID and timestamp. Evaluation metrics cover currently retained matched events, with individual and common-availability RMSE reported separately.

Start the backend and frontend from the repository root with Python 3.12 and Node.js.

```sh
python -m pip install -r requirements.txt -r dashboard/backend/requirements.txt
uvicorn dashboard.backend.app:app --host 127.0.0.1 --port 8000
```

In a second terminal run the following commands.

```sh
cd dashboard/frontend
npm ci
npm run dev
```

Vite proxies API and WebSocket requests to port 8000. For a single-origin production build run `npm run build` in the frontend directory, then start the backend. FastAPI serves the build at `/`. The map uses the OpenFreeMap Dark basemap and displays its attribution.

The backend reads the root `.env` and supports `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_FUSION_RESULTS_TOPIC`, and `KAFKA_GROUND_TRUTH_TOPIC`. `KAFKA_DASHBOARD_GROUP` defaults to `r3ge_dashboard`. Set `DASHBOARD_EVALUATION=true` to enable simulation-only truth consumption and `/api/evaluation`. `DASHBOARD_STALE_SECONDS` defaults to 30. The Kafka consumer uses latest offsets and does not commit offsets. Use a separate `r3ge_` group for testing.

The API exposes `GET /health`, `/api/vehicles`, `/api/vehicles/{id}`, `/api/vehicles/{id}/history?seconds=300`, `/api/alerts`, `/api/metrics`, and optionally `/api/evaluation?vehicle_id=...`. `WS /ws/live` sends snapshots containing `vehicles`, `metrics`, and `alerts` on connection and on updates. Clients can send a text ping to request a refreshed snapshot. Times in telemetry are Unix seconds, and `received_at` is the backend receive time. Fleet values describe latest non-stale events, while evaluation and charts describe bounded in-memory histories.

The `deploy/dashboard` branch contains a multi-stage image that installs Python packages from the Tsinghua mirror and serves the compiled frontend through FastAPI. Condense documentation describes an HTTP(S) exposure option for application testing, but production routing and WebSocket support depend on the workspace configuration and should be verified there. [Condense Applications](https://docs.zeliot.in/condense/condense-app-getting-started/applications)

## Phase 8 live evaluation

The [experimental report](evaluation/REPORT.md) contains the final deployed-pipeline capture, detector and localization comparisons, recovery metrics, reproducible figures and a static simulation replay.

## Public replay dashboard

Replay Mode uses the [sanitized Phase 8 recording](evaluation/replay/) with 600 events over 9 minutes and 59 seconds. It runs in the browser without FastAPI, Kafka, or deployment secrets. The fleet map, vehicle history, anomaly feed and simulation evaluation use events at or before the playback cursor. Simulation metrics are for the selected vehicle and history window. **Benchmark Results** uses the separate 1,800-event Phase 8 experiment. OpenFreeMap provides the optional basemap. The map keeps its telemetry layers if the basemap request fails.

To preview the production replay build locally with Node.js 22, run from the repository root

```sh
npm ci --prefix dashboard/frontend
npm run build:replay --prefix dashboard/frontend
npm run preview --prefix dashboard/frontend -- --mode replay --host 127.0.0.1
```

The existing `npm run dev` and `npm run build` commands default to Live Mode. From a full checkout, the Live dashboard offers **Open recording** to switch modes. The public build always starts in Replay Mode and writes to a separate `dist-replay` directory. View links use hash navigation, so they work on a static server without rewrite rules.

### Vercel settings

Import `FluffySce/vehicle_location_integrity` into a Vercel project. Set the Production environment’s **Branch Tracking** to `deploy/replay` and use the repository root. The checked-in `vercel.json` provides the install command, build command and output directory.

| Setting | Value |
| --- | --- |
| Production branch | `deploy/replay` |
| Root Directory | Repository root |
| Framework Preset | Other |
| Node.js Version | 22.x |
| Install Command | `npm ci --prefix dashboard/frontend` |
| Build Command | `npm run build:replay --prefix dashboard/frontend` |
| Output Directory | `dashboard/frontend/dist-replay` |
| Environment Variables | None |
