# Deployment

Deployment branches package one application each. Use [Condense configuration](CONDENSE.md) for topics, groups, permissions and environment variables. Keep credentials in runtime settings.

## Condense applications

In **Applications**, import the repository and choose the deployment branch for the application. Build the root Dockerfile, publish using the indicated application type and version, then add that published version to the workspace. Match pipeline topic settings to the runtime configuration. Use one replica where per-vehicle state or event joins require a single consumer. Check the Pipeline Canvas and logs for processing and connection status.

| Application | Branch | Type | Build image / version |
| --- | --- | --- | --- |
| Telemetry Enrichment | `deploy/enrichment` | `TRANSFORM` | `telemetry-enrichment:v1.0` |
| Physics Localization Engine | `deploy/physics` | `TRANSFORM` | `physics-localization:v1.1` |
| ML Anomaly Detection | `deploy/ml` | `TRANSFORM` | `ml-anomaly-detection:v1.0` |
| Evidence Fusion Engine | `deploy/fusion` | `TRANSFORM` | `evidence-fusion:v1.0` |
| Dashboard output | `deploy/dashboard` | `OUTPUT_CONNECTOR` | Use the existing workspace application and published version |
| Vehicle Telemetry Collector (optional diagnostic sink) | `deploy/collector` | `OUTPUT_CONNECTOR` | `telemetry-collector:v1.0` |

Configure the native Telematics Simulator separately to publish the source topic. The dashboard branch uses a multi-stage image to serve the compiled Live Mode frontend with FastAPI. Confirm HTTP and WebSocket exposure with the target workspace before relying on it for public access. The [public replay](#public-vercel-replay) uses a separate deployment. [Condense Applications](https://docs.zeliot.in/condense/condense-app-getting-started/applications) · [Condense Connectors](https://docs.zeliot.in/condense/condense-app-getting-started/connectors)

### Optional collector storage

The collector writes original events and Kafka topic, partition and offset to `data/telemetry.db` locally and `/app/data/telemetry.db` in the container. It commits Kafka offsets after a successful SQLite transaction. Replaying the same offset against the same database keeps one row per topic, partition and offset. A new group starts at the earliest retained offset. Invalid JSON or a failed write stops the collector and leaves the affected offset uncommitted.

Container-local storage can be lost on redeploy even if Kafka offsets survive. Run a single instance and confirm persistent mount support before relying on this sink for durable history. Where supported, use a writable volume at `/app/data` for UID/GID `10001:10001`. Check connector logs for successful persistence and offset commits.

## Public Vercel replay

The [public application](https://r3ge-integrity.vercel.app/) serves a sanitized recording and benchmark assets. It needs neither Condense credentials nor a backend. Production and local Live Mode builds continue to use `dashboard/frontend/dist`; Replay Mode has its own output directory.

Import `FluffySce/vehicle_location_integrity` into Vercel. Set Production Branch Tracking to `deploy/replay` and use the repository root. The commands and output are set in [vercel.json](../vercel.json).

| Setting | Value |
| --- | --- |
| Production branch | `deploy/replay` |
| Root directory | Repository root |
| Framework preset | Other |
| Node.js | 22.x |
| Install | `npm ci --prefix dashboard/frontend` |
| Build | `npm run build:replay --prefix dashboard/frontend` |
| Output | `dashboard/frontend/dist-replay` |
| Environment variables | None |

Hash navigation keeps the Fleet, Simulation and Benchmark tabs available on a static host without rewrite rules. Public basemap tiles are optional and loaded by the browser. [Vercel Git deployment](https://vercel.com/docs/git)
