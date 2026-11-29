# Architecture

The diagram separates deployed inference, controlled simulation truth, offline work and replay.

![R3GE Integrity architecture](assets/architecture/r3ge-architecture.svg)

## Repository map

| Location | Responsibility |
| --- | --- |
| [services/](../services/) | Collector plus independent enrichment, physics, ML and fusion applications |
| [dashboard/backend/](../dashboard/backend/) | FastAPI Kafka consumer, in-memory live histories, API and WebSocket |
| [dashboard/frontend/](../dashboard/frontend/) | React fleet, evaluation and benchmark views for Live Mode and Replay Mode |
| [evaluation/](../evaluation/) | Final capture tools, sanitized source data, metrics, report, replay and charts |
| [scripts/](../scripts/) and [tests/](../tests/) | Earlier telemetry diagnostics and offline regression and evaluation tools |
| [docs/](README.md) and [submission/](../submission/SUBMISSION.md) | Setup, design and release material |

The topic table in [Condense configuration](CONDENSE.md#topics-and-consumer-groups) links each Kafka stream to its versioned JSON Schema. Transform outputs use the vehicle ID as Kafka key, and observed events retain their enrichment event ID. The native simulator is the trigger source. The optional SQLite collector is a diagnostic side sink and is outside the inference path.

## Synthetic telemetry enrichment

The enrichment transform uses the source `vehicleId` and event timestamp to drive independent simulated vehicles. All output is marked `synthetic: true`. The coordinates and measurements describe synthetic vehicles and do not reconstruct real vehicle locations. The transform ignores the native simulator's coordinates, speed, RPM, and ignition. Both outputs carry the source topic, partition, and offset. Their shared `eventId` is `topic:partition:offset`, and both Kafka record keys are `vehicleId`.


The simulation uses one-second kinematic steps with seeded driving commands, including braking, stops, and turns. Default limits for truth are 30 m/s speed, 2.5 m/s² acceleration, 4 m/s² braking, 0.25 rad/s yaw rate, and 2.5 m/s² lateral acceleration. GPS noise is applied in local north/east meters, and the motion sensors have independent Gaussian measurement noise. Output headings use degrees clockwise from north. Positive yaw increases the heading. The simulation has no road network, routing, or vehicle dynamics model.

Each vehicle accepts strictly increasing timestamps. Invalid, duplicate, regressing, and age-window-rejected triggers are logged and committed without producing either output. After a long gap, the simulation runs normal motion for up to the configured gap limit, brakes for as long as time permits, and remains parked for the remainder. Vehicle state lives in memory. Run one replica to keep each vehicle's input history in one process. A restart begins each vehicle at its seeded starting position when its next trigger arrives, so replay from a different starting offset can change values while preserving event IDs.

GPS faults start only on eligible events, after the first healthy fix and outside any active fault or cooldown. Each configured type has a probability per eligible event and a duration in event-time seconds. Probabilities must total at most 1. Spoofing adds a fixed abrupt bias, drift ramps a bias over the configured duration, and excessive noise adds Gaussian GPS error. Their severity is configured in meters. Dropout makes both coordinates null. Freeze reuses the last healthy fix while the simulated vehicle continues its normal motion. Duration controls dropout and freeze. The truth stream reports null severity for dropout and the measured stale-fix error for freeze. GPS fault settings never affect simulated motion or the independent motion sensors.

The transform synchronously commits accepted input offsets only after both Kafka delivery callbacks report success. A delivery or commit failure stops processing so a later offset cannot skip the failed event. The topics are published separately, so a partial publish or failed commit can leave duplicates or a temporarily unpaired record. Deduplicate by `eventId` within each topic. A full replay from the same starting offsets and with the same settings is needed to reproduce payload values after a restart.

## Physics localization

The physics transform consumes enriched sensor observations and publishes to `r3ge_physics_results` with `vehicleId` as the Kafka key and the original `eventId` for downstream deduplication. Its inputs are reported GPS, wheel speed, compass heading, longitudinal acceleration, and gyro yaw rate. Ground truth and anomaly labels are used only by the offline evaluator. See the [physics result schema](../physics-result.schema.json).

The estimator advances separately for each vehicle in event time. It averages the starting and ending wheel speeds over an interval, uses acceleration only to estimate a missing ending speed, and applies a small stationary deadband. The gyro propagates heading from the previous estimate. When the compass is also available, its absolute heading dominates, with less gyro weight over longer intervals because enrichment reports the instantaneous endpoint yaw rate. The model uses the midpoint bearing and a constant-turn chord approximation to move along a spherical geodesic. With sparse sampling, motion changes within the interval are uncertain because the inputs describe only its endpoints.

The position filter uses a scalar covariance `P` for isotropic horizontal uncertainty. It inflates `P` for elapsed time, wheel and heading noise, uncertain interpolation, missing motion, and gaps. For an approved tracking fix it moves by `K = P / (P + R)` times the position innovation, with `R = gps_sigma_m²`, and reduces the covariance to `(1 - K)P`. The output uncertainty is `sqrt(P)` per horizontal axis. Gaps over 20 seconds are flagged and inflate uncertainty. Endpoint integration continues through 35 seconds by default. For longer gaps, prediction extrapolates from the previous observed motion for at most 20 seconds and breaks the continuity needed for motion validation.

During tracking, GPS gates check absolute residual, standardized innovation `residual / sqrt(P + R)`, implied speed, disagreement against the wheel-derived chord, repeated coordinates during supported motion, and a rolling motion-only displacement window. The reported wheel-speed disagreement compares GPS chord speed with mean wheel speed since the reference fix, or since the previous candidate during recovery. The gate accounts for turning by comparing the two chords and allows more interpolation error on sparse samples. The first usable fix seeds the position with status `bootstrap_unverified`. Without a usable fix, a new vehicle reports a null position.

In v1.1, repeated rejections, uncertainty growth, or an aging GPS anchor move the filter into recovery. A candidate track can accumulate even when it is far from the stale prior. GPS displacement must agree with the wheel and heading/gyro-derived motion on consecutive links and across the entire candidate window. Moving recovery requires at least three fixes across eight seconds and 20 meters of supported travel. Stationary recovery requires a cluster of at least five fixes across 16 seconds and uses its centroid. A large discontinuity observed directly after an accepted fix puts that offset track on hold while motion supports its continuity. If continuity is lost, a coherent sustained offset can be indistinguishable from legitimate recovery using motion sensors alone.

The output exposes `recovery_status`, `recovery_candidate_count`, `estimate_stale`, and `position_confidence`. A re-anchor uses the candidate position, resets the uncertainty to at least 15 m, and reports `position_confidence: "provisional"`. The provisional label persists through later tracking fixes. `gps_accepted` means the service used the fix for localization, including a provisional re-anchor.

The anomaly score is a heuristic on `[0, 1]`. It starts from half the largest normalized gate ratio, is at least 0.5 for a rejected fix, and reaches 1 for unavailable or invalid GPS or a sufficiently large inconsistency. A bootstrap fix has score 0 because no independent residual is available. The score expresses observed inconsistency or loss of availability. A residual alone cannot identify spoofing or another cause.

Duplicate and regressing events are discarded. Missing individual measurements still produce results with warnings. Invalid event identities are logged and discarded. Valid results are published and acknowledged before the source offset is committed. A publish or commit failure stops consumption. A retry may publish the same `eventId` again. Estimator state is held in memory and resets on restart. Use one replica so each vehicle's history stays in one process. A biased initial fix or sufficiently gradual drift can evade these checks, and dead reckoning can drift without an accepted absolute fix.

## ML anomaly detection

The ML transform consumes enriched GPS and motion observations and publishes [ML results](../ml-result.schema.json) keyed by `vehicleId`. It shares the input `eventId` with the physics transform. ML inference subscribes only to enriched telemetry. Ground truth is used offline for evaluation and threshold calibration, and physics results are used only for comparison.

Features use per-vehicle causal windows of up to 32 seconds. They include GPS displacement and speed, wheel-speed and heading disagreement, acceleration and yaw consistency, repeated GPS while wheels indicate movement, and GPS availability. Short and long displacement comparisons measure sustained directional disagreement and GPS motion at low wheel speed. The path approximation uses wheel-speed endpoints with a bounded acceleration correction, and measured heading with short-interval gyro support. GPS gaps clear the displacement window. The first two events for a vehicle, or after a sampling gap over 35 seconds, have nullable scores and `model_ready: false`. Duplicate and regressing events are skipped.

The artifact contains an 80-tree Isolation Forest over GPS disagreement features and a reconstruction autoencoder with topology **23 → 18 → 5 → 18 → 23**. Both fit only normal synthetic windows. Preprocessing uses `log1p`, training medians for missing values, a robust interquartile scale, and clipping. The autoencoder weights reconstruction errors on persistent-motion features more heavily. Both scores map to empirical percentiles of frozen validation-normal scores. The combined score takes the maximum of the forest score and an attenuated autoencoder score. A reported GPS dropout sets the combined score to 1 after warm-up. The attenuation and decision thresholds are selected on a labeled synthetic validation split with a 10% normal false-positive budget and extra weight on drift recall. These scores are heuristic indicators. Feature reasons report prominent measured deviations.

Training, calibration, and test data use distinct vehicle IDs, seeds, and time ranges. New per-vehicle feature histories are built for every split. The live holdout uses a recent read-only capture inside Kafka's 30-minute retention window. It is joined by `eventId` for scoring, with neither data nor labels used to fit the artifact or set its thresholds. Published live telemetry describes simulated vehicles. Drift that develops slowly, sparse turns, subtle spoofing after a gap, and measurement jitter can evade detection or produce false positives.

## Evidence fusion and trust scoring

The fusion transform reads physics and ML results and emits one [fusion result](../fusion-result.schema.json) keyed by `vehicleId`. It joins on `eventId` and checks both vehicle ID and event timestamp. It copies the engine scores, statuses, positions, uncertainty, and reason codes into dashboard-ready evidence. Ground truth is reserved for offline evaluation.

### Join, offsets, and replay

The join accepts either arrival order. Its default 2-second timeout starts on local monotonic time at the first receipt. A missing counterpart, identity conflict, or capacity eviction produces a degraded result that explains why. A single replica bounds the pending join to 1,024 events, the uncommitted receipt ledger to 4,096 records, and the per-vehicle state cache to 4,096 vehicles by default. An acknowledged ID remains in a bounded recent cache, so late counterparts and duplicates are skipped while it is retained. Conflicting same-source duplicates keep the first payload and report the conflict.

A matched or degraded output must be acknowledged before its input receipts become eligible for commit. Kafka commits advance through the resolved prefix of each partition. For example, publishing offset 11's joined result cannot advance past offset 10 while 10's counterpart is pending. Invalid JSON or event identities are explicitly logged and discarded. A broker error, failed output acknowledgment, failed commit, or partition ownership change stops processing. Graceful shutdown closes without committing unresolved buffered events.

Delivery is at least once. A restart, partial offset commit, fresh offset replay, or evicted deduplication ID can yield repeat output with the same `eventId`, potentially with different evidence availability. Consumers can deduplicate by `eventId` and prefer a combined result when both variants exist. An older result is still published for its event ID, with an `out_of_order` reason, and its assessment cannot modify the newer vehicle's fusion history. Consumers displaying latest vehicle state should compare event timestamps. Join expiry measures local processing time and can be delayed by a blocked Kafka publish or commit.

### Integrity and localization

The calibration replay compared three rule sets and a naïve union baseline. The default ML-led rule alerts on a ready ML decision, a strong independent physical contradiction, or an actual missing/invalid GPS observation. Speed impossibility, freeze during motion, an observed jump, or corroborating innovation and motion residuals are strong physics evidence. A quiet reacquisition is unknown. Weak disagreements increase displayed suspicion when repeated. An eight-second hysteresis window holds a cautious integrity classification after an alert without counting each subsequent healthy fix as a new anomaly. Both trust and displayed anomaly scores are heuristic indicators.

Integrity states are `trusted` for a currently supported GPS fix, `suspicious` for weak, isolated, or recently observed evidence, `untrusted` for strong conflicts or invalid fixes, `unavailable` for explicit GPS loss, and `unknown` when evidence is insufficient. Modes `combined`, `physics_only`, and `ml_only` identify which streams arrived. A received ML warm-up result preserves the combined mode while withholding the ML vote.

Fresh accepted physics estimates can be selected within a 30 m uncertainty ceiling. Provisional anchors have low confidence. A raw fix can be selected when both engines support it and the physics coordinates are unusable. Motion fallback requires a recent corroborated anchor and a fresh prediction. If a suspicious GPS fix was already used by physics, the engine lowers trust in that anchor until three clean, corroborated fixes arrive. When the current GPS-corrected estimate supplied the only uncertainty value, a selected prior prediction carries null uncertainty. Stale, poorly supported, or high-uncertainty positions can be withheld. ML-only results carry no selected position.

## Dashboard consumers

The Condense dashboard output connector consumes fusion results. The local live dashboard uses the same Kafka interface directly, and supports a separate simulation evaluation option that joins fusion with ground truth. The public Vercel app reads a versioned, sanitized recording and static benchmark assets. It does not query Kafka. Dashboard history and health indicators represent the currently selected mode and window.

Regenerate the architecture files from the repository root with `python docs/assets/architecture/generate.py`. The generator uses ImageMagick and DejaVu Sans / DejaVu Sans Mono. See [reproducibility](REPRODUCIBILITY.md) for benchmark figures.
