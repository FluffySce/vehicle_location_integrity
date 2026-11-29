# R3GE Integrity

R3GE Integrity is a vehicle localization integrity system. It checks whether a reported GPS position agrees with how the vehicle appears to be moving. It can return a supported alternative position or withhold a position when the evidence is too weak.

[Open the interactive dashboard](https://r3ge-integrity.vercel.app/) · [Detailed documentation](docs/README.md) · [Experimental report](evaluation/REPORT.md)

**Demo video:** [https://youtu.be/xRIlU8_doBc]

![Public R3GE Integrity replay showing fleet status, a selected vehicle, and raw and fusion position traces](docs/assets/screenshots/fleet-overview.png)

## The problem

Fleet operators use vehicle positions to understand where assets are and how they move. A bad fix can create a false route, hide a stop, or make a moving vehicle appear stationary. Some failures are obvious. Others look plausible on a map.

GPS **spoofing** can shift the apparent position using a false signal. **Gradual drift** pulls the position away slowly. A **freeze** repeats an old fix, **excessive noise** makes fixes scatter, and a **dropout** leaves no fix at all. GPS alone offers limited evidence for distinguishing these faults from real movement.

## Our solution

Wheel speed, heading, acceleration and yaw provide an independent description of motion. The **physics engine** uses them to estimate how the vehicle moved, check incoming fixes and recover after an unreliable GPS anchor. The **ML engine** examines recent sensor patterns for disagreement using an Isolation Forest and a reconstruction autoencoder.

**Evidence Fusion** matches both results to the same event, weighs the available evidence and reports the reasons behind its trust decision. It can select a supported position or leave the position unavailable. The dashboard keeps raw GPS separate from the selected position, so a questionable fix is still visible for diagnosis.

## System architecture

![Architecture showing the Condense Kafka pipeline, independent physics and ML transforms, separate simulation truth, offline evaluation and Vercel replay](docs/assets/architecture/r3ge-architecture.svg)

The native **Condense Telematics Simulator** supplies vehicle IDs and event times. **Telemetry Enrichment** generates synthetic trajectories, motion readings and controlled GPS faults. **Physics Localization** and **ML Anomaly Detection** independently consume the enriched observations, so each contributes separate evidence. **Evidence Fusion** joins their outputs and publishes decisions to the **Dashboard Output Connector**.

Enrichment also publishes simulated ground truth on a separate topic for evaluation. Deployed inference receives only observation streams. ML training and calibration happen offline, and runtime inference loads the versioned model. The public replay uses a sanitized subset of the captured output and matching ground truth. See the [technical architecture and schemas](docs/ARCHITECTURE.md).

## How Condense fits into our architecture

Condense runs the live computation. Its native simulator starts the stream, managed Kafka carries the events between applications, and Condense builds, publishes and runs the custom connectors and transforms independently. The Pipeline Canvas shows how the deployments are wired through their topics and exposes component status and logs. [Condense configuration and deployment](docs/CONDENSE.md)

The deployed Dashboard Output Connector is part of the Condense pipeline. The local Live Mode dashboard connects to the fusion Kafka topic through FastAPI. The public Vercel dashboard serves a recorded session, so judges can explore the output without access to the workspace or a continuously running web backend.

[![Condense Pipeline Canvas showing the six deployed R3GE Integrity components, from the Telematics Simulator to the dashboard output](docs/assets/screenshots/condense-pipeline.png)](docs/assets/screenshots/condense-pipeline.png)

## Experimentation

Enrichment simulates vehicle motion and sensor noise, injects GPS faults under controlled conditions, and records the underlying trajectory and fault labels separately. The ML models train on normal observations. Separate development splits support calibration and evaluation without tuning on the final capture.

The final experiment matched **1,800 events across five vehicles over 30 minutes** from the deployed Condense pipeline. The processing was real-time and genuinely deployed. The trajectories, sensor readings and faults were synthetic, so the results establish performance on this simulation rather than on real-world vehicle sensors. [Methodology and reproduction](evaluation/REPORT.md)

## Results and insights

On **1,469 comparable readings**, fusion achieved the highest F1 at the existing decision rules.

| Detector | F1 |
| --- | ---: |
| Physics | 67.1% |
| Isolation Forest | 59.5% |
| Autoencoder | 65.9% |
| Combined ML | 72.6% |
| Evidence Fusion | **75.0%** |

Fusion detected **85 of 92** fully scored fault episodes. The median delay among detected episodes was **0 seconds**, meaning the first anomalous observation was flagged at the observed sampling cadence. Its false-positive rate was **12.5%**. Physics and ML contributed complementary evidence, while gradual drift remained difficult.

![Phase 8 detector precision, recall and F1 on identical labeled observations](evaluation/figures/01_detector_comparison.png)

| Position | RMSE on 921 common observations | Coverage across all 1,800 events |
| --- | ---: | ---: |
| Raw GPS | 37.56 m | 95.8% |
| Physics | 14.53 m | 100% |
| Fusion | 14.51 m | 53.0% |

Physics and fusion had nearly identical error on common observations. Fusion deliberately withheld poorly supported positions, so its lower error on independently returned positions comes with lower coverage.

![Phase 8 localization error on 921 observations with positions from all three methods](evaluation/figures/06_common_localization.png)

All **1,800** fusion outputs matched. Internal fusion join wait was **4.796 ms median** and **6.382 ms p95**. Median physics recovery duration was **27 seconds**. [Full experimental results](evaluation/REPORT.md)

## Limitations and future work

- The validation used synthetic telemetry. Road tests with independently referenced vehicle positions would show how the system performs with real sensors and traffic.
- Gradual drift and coherent false GPS fixes can look like valid motion. Independent absolute references could help confirm provisional anchors and detect when an earlier fix has biased the estimate.
- Withholding reduces position availability. Fleet use cases need to define how much uncertainty and interruption they can tolerate.
- The primary detection comparison excluded **331 unknown classifications**. End-to-end latency remains unmeasured because clock alignment was unverified.

## Try it yourself

[Open the public interactive replay](https://r3ge-integrity.vercel.app/). It contains **600 recorded Condense events over 9 minutes and 59 seconds**. Play, pause, restart, seek or change speed. Select a vehicle to compare trajectories and inspect anomaly evidence, then switch to simulation evaluation or the full benchmark. The public site displays a recording.

For Live Mode, use Python 3.12 and Node.js 22. Copy [.env.example](.env.example) to an ignored root `.env` and set your own Condense connection settings and an independent dashboard consumer group. From the repository root:

```sh
python -m pip install -r requirements.txt -r dashboard/backend/requirements.txt
uvicorn dashboard.backend.app:app --host 127.0.0.1 --port 8000
```

In a second terminal, run `npm ci --prefix dashboard/frontend` and `npm run dev --prefix dashboard/frontend`. See [local setup](docs/LOCAL_SETUP.md) for the API, screenshots and tests, and [deployment](docs/DEPLOYMENT.md) for Condense and Vercel.

## Team and license

**Team members** · Farhan Khan, Affaan Jaweed, and Mohammed Abrar.

Released under the [MIT License](LICENSE).
