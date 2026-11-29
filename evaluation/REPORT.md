# R3GE Integrity · Final live experimental evaluation

Measured on **29 November 2026**, using an 1,800-second observation window from the deployed Condense pipeline. Fusion produced the highest F1 of the five detectors at the existing decision rules, with higher recall and more false positives than Combined ML. Gradual drift remained a weak point.

**The vehicle trajectories, motion measurements and injected GPS faults are synthetic.** The processing pipeline was genuinely deployed and processed a live stream. These results do not establish performance on real-world vehicle sensor data. This capture is independent of earlier offline synthetic experiments and earlier live-collected replays.

## Architecture

```mermaid
flowchart LR
    A[Native telematics simulator] --> B[Telemetry enrichment]
    B --> C[Physics localization v1.1]
    B --> D[ML anomaly detection v1.0]
    C --> E[Evidence fusion v1.0]
    D --> E
    E --> F[R3GE Integrity dashboard]
    B -. simulation reference .-> G[Phase 8 evaluation]
    A -. raw Kafka stream .-> G
    B -. enriched Kafka stream .-> G
    C -. physics Kafka stream .-> G
    D -. ML Kafka stream .-> G
    E -. fusion Kafka stream .-> G
```

## Capture and alignment

The debug reader used a new `r3ge_` group ID, explicit partition assignment, disabled commits and offset storage, and snapshot high watermarks. It read the preceding 30 minutes by Kafka message timestamp, bounded by each partition’s retained offsets. Capture took **1.85 s** from **07:12:26.284 to 07:12:28.136 UTC**. Source event times ran from **06:42:26 to 07:12:26 UTC**. All 12 selected partitions reached their captured end. Observed throughput was **1.00 aligned event/s** across the fleet, using the source event-time span.

The raw stream has no `eventId`. Its ID was reconstructed from its Kafka topic, partition and offset using the enrichment service’s source-ID format. The evaluator validated payloads against the repository schemas, joined all six streams by ID, then required equal vehicle IDs and source event timestamps. There were zero cross-stream identity mismatches and zero conflicting duplicate IDs.

| Topic | Parsed | Invalid JSON / schema | Duplicates | Unmatched |
| --- | --- | --- | --- | --- |
| r3ge_vehicle_telematics | 1800 | 0 / 0 | 0 | 0 |
| r3ge_enriched_telemetry | 1800 | 0 / 0 | 0 | 0 |
| r3ge_ground_truth | 1800 | 0 / 0 | 0 | 0 |
| r3ge_physics_results | 1800 | 0 / 0 | 0 | 0 |
| r3ge_ml_results | 1800 | 0 / 0 | 0 | 0 |
| r3ge_fusion_results | 1800 | 0 / 0 | 0 | 0 |

| Vehicle | Matched events |
| --- | --- |
| 20101090 | 373 |
| 20101091 | 361 |
| 20101092 | 366 |
| 20101093 | 346 |
| 20101094 | 354 |

| Injected category | Aligned events | Five-detector cohort |
| --- | --- | --- |
| Normal | 1383 | 1076 |
| Gradual drift | 106 | 89 |
| Spoofing | 64 | 57 |
| Freeze | 95 | 95 |
| Excessive noise | 76 | 76 |
| GPS dropout | 76 | 76 |

## Detection

The physics baseline uses the existing score cutoff of 0.50. Isolation Forest and Autoencoder use their versioned artifact’s individual thresholds, both 0.9025 at displayed precision. Combined ML and Fusion use the emitted `is_anomaly` flags. No thresholds were fitted on this capture. GPS dropout counts as a positive event. Normal observations form the false-positive denominator.

The primary comparison uses **1,469 identical events** with five interpretable predictions. Fusion marked 331 events unknown with a null fused score and trust. Two of those events also had ML warm-up, so 331 events were excluded in total. No physics scores were missing. The secondary operational comparison treats the emitted fusion flag as the alarm signal even when integrity is unknown, while still excluding the two ML warm-up events. The two cohorts answer different questions and have different class composition.

### Comparable predictions

| Detector | Precision | Recall | F1 | False-positive rate | TN / FP / FN / TP |
| --- | --- | --- | --- | --- | --- |
| Physics | 58.1% | 79.4% | 67.1% | 20.9% | 851 / 225 / 81 / 312 |
| Isolation Forest | 64.9% | 55.0% | 59.5% | 10.9% | 959 / 117 / 177 / 216 |
| Autoencoder | 70.3% | 62.1% | 65.9% | 9.6% | 973 / 103 / 149 / 244 |
| Combined ML | 70.8% | 74.6% | 72.6% | 11.2% | 955 / 121 / 100 / 293 |
| Fusion | 70.1% | 80.7% | 75.0% | 12.5% | 941 / 135 / 76 / 317 |

### Operational alarm flags · 1,798 events

| Detector | Precision | Recall | F1 | False-positive rate | TN / FP / FN / TP |
| --- | --- | --- | --- | --- | --- |
| Physics | 38.8% | 80.6% | 52.4% | 38.4% | 851 / 530 / 81 / 336 |
| Isolation Forest | 64.9% | 51.8% | 57.6% | 8.5% | 1264 / 117 / 201 / 216 |
| Autoencoder | 66.5% | 58.5% | 62.2% | 8.9% | 1258 / 123 / 173 / 244 |
| Combined ML | 70.8% | 70.3% | 70.5% | 8.8% | 1260 / 121 / 124 / 293 |
| Fusion | 70.1% | 76.0% | 73.0% | 9.8% | 1246 / 135 / 100 / 317 |

### Reading-level detection rates on the primary cohort

| Category | Events | Physics | Isolation Forest | Autoencoder | Combined ML | Fusion |
| --- | --- | --- | --- | --- | --- | --- |
| Normal | 1076 | 20.9% | 10.9% | 9.6% | 11.2% | 12.5% |
| Gradual drift | 89 | 38.2% | 38.2% | 1.1% | 38.2% | 38.2% |
| Spoofing | 57 | 93.0% | 70.2% | 70.2% | 70.2% | 87.7% |
| Freeze | 95 | 95.8% | 81.1% | 95.8% | 82.1% | 94.7% |
| Excessive noise | 76 | 76.3% | 85.5% | 47.4% | 85.5% | 88.2% |
| GPS dropout | 76 | 100.0% | 0.0% | 100.0% | 100.0% | 100.0% |

### Episode detection and latency

An episode is a contiguous per-vehicle run with the same non-normal label. The first and last runs were excluded if their boundary was censored. Further, 12 bounded episodes had at least one unavailable prediction and were excluded across all methods. A detection is the first flagged reading during the episode. Latency is measured from the first observed anomalous reading and is summarized only for detected episodes. Zero means the first observed anomalous reading was flagged.

| Detector | Detected / evaluated | Median (s) | p95 (s) | Maximum (s) |
| --- | --- | --- | --- | --- |
| Physics | 84 / 92 | 0.00 | 10.55 | 24.00 |
| Isolation Forest | 60 / 92 | 0.00 | 8.10 | 15.00 |
| Autoencoder | 76 / 92 | 0.00 | 11.00 | 16.00 |
| Combined ML | 81 / 92 | 0.00 | 8.00 | 15.00 |
| Fusion | 85 / 92 | 0.00 | 8.00 | 15.00 |

| Category | Physics | Isolation Forest | Autoencoder | Combined ML | Fusion |
| --- | --- | --- | --- | --- | --- |
| Gradual drift | 4/12 · 13.50 s | 6/12 · 8.00 s | 1/12 · 0.00 s | 6/12 · 8.00 s | 6/12 · 8.00 s |
| Spoofing | 16/16 · 0.00 s | 16/16 · 0.00 s | 14/16 · 0.00 s | 16/16 · 0.00 s | 16/16 · 0.00 s |
| Freeze | 25/25 · 0.00 s | 21/25 · 0.00 s | 25/25 · 0.00 s | 21/25 · 0.00 s | 25/25 · 0.00 s |
| Excessive noise | 18/18 · 0.00 s | 17/18 · 0.00 s | 15/18 · 3.00 s | 17/18 · 0.00 s | 17/18 · 0.00 s |
| GPS dropout | 21/21 · 0.00 s | 0/21 · — | 21/21 · 0.00 s | 21/21 · 0.00 s | 21/21 · 0.00 s |

The last table shows episode count followed by median detection delay. Fusion caught 85 of 92 episodes, including 6 of 12 fully scored drift episodes. On the broader operational cohort it flagged 34 of 106 drift readings, the same as Combined ML and Isolation Forest. Physics flagged 51 of 106 on that cohort, with substantially more normal alarms.

## Localization

Raw GPS in this comparison is the noisy or fault-injected GPS observation on the enriched stream, since the native simulator’s coordinates are not part of the synthetic trajectory. Errors are great-circle distances from each returned position to the matching simulated reference, using a mean Earth radius of 6,371,008.8 m. Coverage is the share of labeled events with a returned position. The common set is the intersection of returned positions across all three methods.

### Independent availability · 1,800 observations

| Method | Positions | Coverage in cohort | RMSE (m) | Mean (m) | Median (m) | p95 (m) | Max (m) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Raw GPS | 1724 | 95.8% | 57.42 | 21.44 | 4.18 | 148.90 | 543.50 |
| Physics | 1800 | 100.0% | 73.95 | 34.92 | 5.45 | 153.07 | 747.11 |
| Fusion | 954 | 53.0% | 14.37 | 5.65 | 3.21 | 15.38 | 154.44 |

### Common observations · 921 observations

| Method | Positions | Coverage in cohort | RMSE (m) | Mean (m) | Median (m) | p95 (m) | Max (m) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Raw GPS | 921 | 100.0% | 37.56 | 13.96 | 4.02 | 81.04 | 232.94 |
| Physics | 921 | 100.0% | 14.53 | 5.61 | 3.11 | 11.84 | 154.44 |
| Fusion | 921 | 100.0% | 14.51 | 5.59 | 3.12 | 11.62 | 154.44 |

Fusion returned positions for 53.0% of the full window. Its independent RMSE of 14.37 m measures those returned positions only. On 921 common observations, fusion and physics RMSE were nearly equal, 14.51 m and 14.53 m, versus 37.56 m for raw GPS. On common normal observations, raw GPS was more accurate than either estimate. Fusion still returned a position in 33 of 76 dropout readings when raw GPS was unavailable.

### Localization by anomaly and physics phase

Each method cell gives independent RMSE in meters and position coverage. The final column gives common-set RMSE in raw GPS / physics / fusion order. Full distribution statistics for each stratum are in [metrics.json](metrics.json).

| Stratum | Events | Raw GPS | Physics | Fusion | Common n | Common RMSE (m) |
| --- | --- | --- | --- | --- | --- | --- |
| Normal | 1383 | 4.28 · 100.0% | 75.57 · 100.0% | 9.98 · 56.9% | 787 | 4.33 / 9.53 / 9.98 |
| Gradual drift | 106 | 40.06 · 100.0% | 75.66 · 100.0% | 26.60 · 40.6% | 43 | 29.87 / 28.08 / 26.60 |
| Spoofing | 64 | 149.77 · 100.0% | 87.03 · 100.0% | 50.85 · 43.8% | 28 | 150.13 / 50.85 / 50.85 |
| Freeze | 95 | 201.00 · 100.0% | 73.14 · 100.0% | 9.16 · 32.6% | 31 | 130.63 / 9.16 / 9.16 |
| Excessive noise | 76 | 53.33 · 100.0% | 31.17 · 100.0% | 17.76 · 42.1% | 32 | 51.79 / 21.01 / 17.76 |
| GPS dropout | 76 | — · 0.0% | 59.86 · 100.0% | 9.85 · 43.4% | 0 | — / — / — |
| Startup | 0 | — · — | — · — | — · — | 0 | — / — / — |
| Recovery | 787 | 72.70 · 94.8% | 109.02 · 100.0% | 25.26 · 9.9% | 78 | 25.27 / 25.26 / 25.26 |
| Steady State | 1013 | 42.21 · 96.5% | 21.98 · 100.0% | 12.97 · 86.5% | 843 | 38.50 / 13.10 / 13.08 |

Startup means a physics output marked uninitialized or bootstrap-unverified. No such outputs occurred in the retained window. Recovery covers stale estimates and searching, collecting or reanchored states. Steady state is the remaining tracking stream and can include provisional positions. Recovery errors remain in all full-window aggregates.

## Recovery and reliability

| Measure | Observed value |
| --- | --- |
| Recovery with an observable start and terminal state | 95 reanchors out of 95 resolved attempts |
| Censored recovery | 3 reanchors already in progress at capture start, 2 attempts open at capture end |
| Recovery duration | Median 27 s, mean 35.98 s, p95 100.30 s, max 202 s |
| Physics stale outputs | 689/1,800 (38.3%) |
| Physics outputs with provisional confidence | 1,111/1,800 (61.7%) |
| New reanchor events | 98/1,800 (5.4%) |
| Reanchor quality | 5 of 98 during injected anomalies. Median error 4.10 m, max 154.44 m |
| Fusion joins | 1,800/1,800 matched |
| Fusion modes | 1,800 combined, 0 physics-only, 0 ML-only |
| Withheld fusion positions | 846/1,800 (47.0%) |
| Matched fusion join wait | Median 4.796 ms, mean 6.121 ms, p95 6.382 ms, max 383.055 ms |
| End-to-end latency | Unmeasured. Clock alignment and timestamp provenance were not established |

A resolved attempt starts at the first visible searching or collecting output and ends at reanchor or a visible exit from recovery. The 95/95 figure measures observed protocol completion. The two open attempts are censored and some reanchors remained materially wrong. Fusion join wait comes from its local monotonic clock, so it measures synchronization inside fusion.

## Findings and limitations

- On the primary cohort, fusion improved F1 from 72.6% for Combined ML to 75.0%, raising recall by 6.1 percentage points and false positives by 1.3 points. It improved spoofing and freeze detection over Combined ML. The ranking by F1 also held on the broader operational-alarm cohort.
- Gradual drift remained difficult. The autoencoder alone flagged only one drift reading, and fusion matched Combined ML rather than improving drift detection. Long coherent false fixes can also resemble valid recovery when only motion and GPS are available.
- The largest recovery error and the frequency of withheld positions are operational costs visible in the full window. The nearly identical common-set physics and fusion RMSE suggests fusion’s chief localization contribution here was deciding when to return a position.
- The sample is one retained half-hour from five synthetic vehicles. Startup and degraded join modes were absent, and the evaluation did not compare versions on identical events. Episode estimates depend on capture boundaries, label transitions and complete scores. No claims of representative real-world prevalence or field performance follow from this capture.

## Figures

Both PNG and SVG exports are in [figures/](figures/). The timeline and trajectory use the lowest vehicle ID in the fixed first ten-minute slice. The remaining figures use the entire applicable cohort. The trajectory plot uses local metric axes for readability. It breaks at unavailable positions. The localization evaluator uses geodesic distances.

## Reproduction

From the repository root, install the project’s Python dependencies and Matplotlib 3.10.8 in an evaluation environment. To reproduce the metrics, replay and figures from the exact sanitized capture committed here, run

```sh
python evaluation/analyze.py
python evaluation/figures.py
```

[dataset.json.gz](dataset.json.gz) contains the schema-checked evaluation projection and join audit. [replay/](replay/) holds a fixed ten-minute static replay of 600 records spanning 599 seconds, including all six classes, recovery and 288 withheld positions. The uncompressed session is 1,245,942 bytes.

To evaluate a new live window, use the following commands from the repository root with the existing root `.env`. This replaces the local evaluation dataset, generated metrics and figures with a new experiment. Keep the private capture outside Git.

```sh
capture_dir="$(mktemp -d)/capture"
python evaluation/capture.py "$capture_dir"
python evaluation/analyze.py --capture "$capture_dir"
python evaluation/figures.py
```
