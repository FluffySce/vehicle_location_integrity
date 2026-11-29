# Local setup

Use Python 3.12 and Node.js 22. In a Python virtual environment, install the services and dashboard dependencies from the repository root.

```sh
python -m pip install -r requirements.txt -r dashboard/backend/requirements.txt
npm ci --prefix dashboard/frontend
```

## Live Mode

Copy [the environment template](../.env.example) to the ignored root `.env`. Supply your workspace connection settings. Give the local viewer an independent consumer group in `KAFKA_DASHBOARD_GROUP`. See [Condense configuration](CONDENSE.md) for details. The dashboard consumes from the latest available position and does not commit offsets. Set `DASHBOARD_EVALUATION=true` to opt into simulation ground truth.

Run FastAPI and Vite in separate terminals.

```sh
uvicorn dashboard.backend.app:app --host 127.0.0.1 --port 8000
npm run dev --prefix dashboard/frontend
```

Open the Vite URL printed in the second terminal. Vite proxies API and WebSocket traffic to port 8000. For a same-origin build, run `npm run build --prefix dashboard/frontend` and open FastAPI on port 8000. The live dashboard holds bounded state in memory, so a restart begins with an empty history.

| Interface | Response |
| --- | --- |
| `GET /health`, `GET /api/metrics` | Backend, Kafka and stream freshness information |
| `GET /api/vehicles`, `GET /api/vehicles/{id}` | Current vehicle summaries |
| `GET /api/vehicles/{id}/history?seconds=300` | Rolling event history |
| `GET /api/alerts` | Bounded integrity alert feed |
| `GET /api/evaluation?vehicle_id={id}` | Optional joins and errors against simulated positions |
| `WS /ws/live` | Sends a `snapshot` with vehicles, metrics and alerts at connection and on updates. A text ping requests a fresh snapshot. |

Telemetry timestamps are Unix seconds. The backend’s `received_at` records receipt time. Live overview statistics describe current non-stale events. Simulation evaluation compares independent coverage with error on the common set.

## Replay Mode

From the repository root:

```sh
npm run build:replay --prefix dashboard/frontend
npm run preview --prefix dashboard/frontend -- --mode replay --host 127.0.0.1
```

The static preview replays the sanitized recording with no backend. From a full checkout, the Live Mode build can also open the recording in its **Open recording** mode. The live build and replay build write to separate directories.

## Visual walkthrough

These images were captured from the public Vercel replay using an unauthenticated Chrome session.

| View | Screenshot |
| --- | --- |
| Per-vehicle signals, anomaly explanations and engine evidence | [Vehicle diagnostics](assets/screenshots/vehicle-diagnostics.png) |
| Simulated labels and matched localization estimates | [Simulation evaluation](assets/screenshots/simulation-evaluation.png) |
| Metrics from the full experiment | [Benchmark Results](assets/screenshots/benchmark-results.png) |

The live and replay maps use OpenFreeMap with OpenMapTiles and OpenStreetMap contributor attribution. Preserve the credit on screenshots, maps and demo materials. [OpenFreeMap attribution](https://openfreemap.org/) · [OpenStreetMap copyright and license](https://www.openstreetmap.org/copyright)

See [reproducibility](REPRODUCIBILITY.md) for offline tests.
