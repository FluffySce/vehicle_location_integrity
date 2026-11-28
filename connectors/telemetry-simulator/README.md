# Vehicle Telemetry Simulator

A Python Custom Input Connector for Condense. It emits two JSON records per vehicle per publish frame. The `telemetry` record contains noisy measurements, and the `ground_truth` record contains the corresponding clean readings.

## Run locally

Use Python 3.11 or newer for stdout mode and unit tests. From the monorepo root, run:

```bash
cd connectors/telemetry-simulator
SIM_OUTPUT=stdout SIM_REALTIME=false SIM_MAX_FRAMES=1 python3 main.py
python3 -m unittest discover -s tests -v
```

The sample command prints one matched pair as two JSON lines. Stdout mode and the tests use only the Python standard library. Logs go to stderr. Run `python3 main.py` for a continuous, real-time stream in the default stdout mode. Ctrl-C and SIGTERM stop the simulation after any frame currently being published.

Build and run the container locally with this directory as the build context:

```bash
docker build -t telemetry-simulator .
docker run --rm -e SIM_OUTPUT=stdout -e SIM_REALTIME=false -e SIM_MAX_FRAMES=1 telemetry-simulator
```

## Motion and sensors

The rear-axle kinematic bicycle model advances east, north, and body heading in fixed 50 ms steps. With speed `v`, front steering angle `δ`, and wheelbase `L`, yaw rate is `v × tan(δ) / L`. Each step integrates the arc from the mean speed and midpoint steering angle, then adds the arc length to the odometer. Forward acceleration is capped at 2.2 m/s², braking at 3.0 m/s², acceleration changes at 3.0 m/s³, and steering at 30° with a 25°/s slew rate.

Each vehicle accelerates, cruises, slows into a left or right turn, brakes to a stop, and restarts after a 3–6 second ignition-off dwell. Vehicles have independent seeded driving and sensor random generators. Adding vehicles or changing noise settings leaves existing driving trajectories reproducible. Matching simulator settings and seeds reproduce the readings on the same Python runtime. Each launch generates a new UUID and anchors simulated time to the current UTC time.

The GPS position comes from a local east/north tangent plane transformed through Earth-centered coordinates to WGS84 latitude and longitude. The model represents a local area around the configured origin. GPS position noise is added in meters on each horizontal axis before conversion. GPS and wheel speed are independently perturbed versions of the same speed. Gaussian noise is centered at zero before speed clipping and heading wrapping. The noisy odometer adds noise to each nonzero sampled distance increment, clips the increment at zero, and holds its reading while stationary. Ignition is a clean boolean in both streams.

## Event schema

See the [telemetry event schema](SCHEMA.md) for field types, units, matched examples, and how to join the two streams downstream.

## Environment variables

| Variable | Default | Meaning |
| --- | --- | --- |
| `SIM_OUTPUT` | `stdout` | `stdout` for JSON Lines or `kafka` for publishing |
| `SIM_VEHICLE_COUNT` | `1` | Number of vehicles, named `vehicle-001` and onward |
| `SIM_WHEELBASE_M` | `2.7` | Wheelbase in meters |
| `SIM_SEED` | `42` | Integer base seed |
| `SIM_PUBLISH_HZ` | `1` | Frames per simulated second, greater than zero and at most 20 |
| `SIM_REALTIME` | `true` | Pace steps in wall time. Use `false` for an unpaced demo |
| `SIM_MAX_FRAMES` | `0` | Total fleet frames before exiting. Zero runs until shutdown |
| `SIM_ORIGIN_LATITUDE_DEG` | `12.9716` | Local origin latitude |
| `SIM_ORIGIN_LONGITUDE_DEG` | `77.5946` | Local origin longitude |
| `SIM_NOISE_GPS_POSITION_M` | `1.5` | Position standard deviation per horizontal axis, in m |
| `SIM_NOISE_GPS_SPEED_MPS` | `0.15` | GPS speed standard deviation, in m/s |
| `SIM_NOISE_GPS_HEADING_DEG` | `1.0` | Heading standard deviation, in degrees |
| `SIM_NOISE_WHEEL_SPEED_MPS` | `0.05` | CAN wheel speed standard deviation, in m/s |
| `SIM_NOISE_STEERING_DEG` | `0.25` | Steering standard deviation, in degrees |
| `SIM_NOISE_YAW_RATE_RAD_S` | `0.01` | Yaw-rate standard deviation, in rad/s |
| `SIM_NOISE_LONGITUDINAL_ACCEL_MPS2` | `0.08` | Acceleration standard deviation, in m/s² |
| `SIM_NOISE_ODOMETER_M` | `0.02` | Distance increment standard deviation, in m |

Set all noise standard deviations to zero to match clean readings. Copy `.env.example` to `.env` for local configuration. Docker accepts it with `--env-file .env`. For a host run, export the values into your shell before starting Python. The application reads process environment variables.

## Kafka and Condense

Set `SIM_OUTPUT=kafka` and supply the workspace's broker addresses via `KAFKA_BOOTSTRAP_SERVERS`. The container includes the Kafka dependency. For a host Kafka run, use Python 3.12 with `python3 -m pip install -r requirements.txt` in a virtual environment before starting `python3 main.py`.

| Variable | Use |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Required in Kafka mode. Comma-separated broker endpoints |
| `KAFKA_SECURITY_PROTOCOL` | Broker security protocol |
| `KAFKA_SASL_MECHANISMS` | Broker SASL mechanism |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | SASL credentials |
| `KAFKA_SSL_CA_LOCATION` | Path to the broker CA bundle |
| `KAFKA_SSL_CERTIFICATE_LOCATION`, `KAFKA_SSL_KEY_LOCATION`, `KAFKA_SSL_KEY_PASSWORD` | Client TLS credentials |
| `KAFKA_CLIENT_ID` | Optional Kafka client identifier |
| `KAFKA_MESSAGE_TIMEOUT_MS` | Delivery timeout including retries. Defaults to `10000` ms |

Provide the broker-specific settings via Condense runtime environment variables or a local ignored `.env`. Mount any TLS files the broker requires in a location readable by the container user. The existing `simulator-output` topic must accept writes from the producer.

The connector sends both streams as UTF-8 JSON to `simulator-output`, keyed by vehicle ID. Configure Condense's Split Utility to read this topic and match `stream = telemetry`. Send matching records to your telemetry topic and the remaining `ground_truth` records to your ground-truth topic. [Condense Applications](https://docs.zeliot.in/condense/condense-app-getting-started/applications) · [Split Utility](https://docs.zeliot.in/condense/condense-app-getting-started/split-utility)

The producer uses Kafka idempotence for broker retries and reuses the same serialized record if the local queue is full. On SIGINT or SIGTERM it flushes queued records before exiting. A terminal delivery failure produces a log entry with the record identity and a nonzero exit status. Each record is delivered independently, so a terminal failure can leave an incomplete pair. [Confluent Python producer documentation](https://docs.confluent.io/kafka-clients/python/current/overview.html)
