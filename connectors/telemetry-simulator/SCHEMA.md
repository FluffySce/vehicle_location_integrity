# Vehicle telemetry event schema

Schema version `1.0` defines the records emitted by the Vehicle Telemetry Simulator. Each simulated sample produces a noisy `telemetry` record and a clean `ground_truth` record from the same vehicle state. Use `telemetry` as the input to downstream logic and the matching `ground_truth` record when evaluating it.

## Transport and identity

- **Kafka topic and key.** Both streams are UTF-8 JSON on `simulator-output`. The record key is the UTF-8 encoding of `meta.vehicle_id`.
- **Split Utility.** Match the top-level `stream` field against `telemetry`. The other simulator stream is `ground_truth`.
- **Pairing.** Join on `(meta.simulation_run_id, meta.vehicle_id, meta.sequence_id)`. Both records share all four `meta` values. Add `stream` to the join key to identify a single record or deduplicate it.
- **Ordering and time.** Sequences start at 1 and increment once per vehicle per publish frame. A restart creates a fresh run ID and resets the sequences. Use event timestamps for elapsed time. The default interval is one second, and configured rates may round each sample up to the next 50 ms simulation tick.
- **Delivery.** The two records are published independently. Downstream joins should handle either arrival order and a missing counterpart if delivery fails.

## Fields

All fields below are present in both streams. Numeric readings are finite JSON numbers. Units are encoded in the field names where applicable.

| Path | JSON type | Meaning |
| --- | --- | --- |
| `schema_version` | String | Always `"1.0"` for this schema |
| `stream` | String | `"telemetry"` or `"ground_truth"` |
| `meta` | Object | Sample identity and event time |
| `meta.vehicle_id` | String | Vehicle identifier, for example `"vehicle-001"` |
| `meta.sequence_id` | Integer | Sample sequence within the vehicle and run, starting at 1 |
| `meta.simulation_run_id` | String | UUID v4 generated at simulator startup |
| `meta.timestamp` | String | UTC simulation event time, formatted as `YYYY-MM-DDTHH:MM:SS.sssZ` |
| `gps` | Object | GPS-like readings |
| `gps.latitude_deg` | Number | WGS84 latitude in degrees, from −90 to 90 |
| `gps.longitude_deg` | Number | WGS84 longitude in degrees, in `[-180, 180)` |
| `gps.speed_mps` | Number | Nonnegative forward speed in m/s |
| `gps.heading_deg` | Number | Body heading clockwise from north at the local origin, in `[0, 360)`. The clean heading holds while stopped |
| `can` | Object | CAN-like readings |
| `can.wheel_speed_mps` | Number | Nonnegative wheel speed in m/s. In ground truth it equals GPS speed |
| `can.steering_angle_deg` | Number | Front-wheel steering angle in degrees. Positive means left |
| `can.yaw_rate_rad_s` | Number | Body yaw rate in rad/s. Positive means counterclockwise, or left |
| `can.longitudinal_accel_mps2` | Number | Longitudinal acceleration in m/s². Positive increases speed and negative decreases it |
| `can.odometer_m` | Number | Cumulative path distance in meters since startup. It is nonnegative and nondecreasing within a vehicle run |
| `can.ignition` | Boolean | Whether ignition is on. The simulator switches it off during the stationary dwell. Both streams report the same value |

## Interpreting measurements

GPS heading wraps at 360°. Use the shortest signed angular difference when comparing headings. Increasing GPS heading corresponds to negative CAN yaw rate because their positive directions are opposite. WGS84 longitude also wraps at the antimeridian.

GPS and wheel speed have independent Gaussian noise in `telemetry`, so they may disagree or report a small positive speed at a stop. Clean yaw rate is consistent with the bicycle model `speed × tan(steering_angle) / wheelbase`, with steering converted to radians. The noisy odometer accumulates perturbed distance increments and holds its value when no motion occurs between samples. Compute distance increments within a single vehicle and run.

## Example pair

The following were generated for the same sample. Readings are rounded here for display. Each line is a separate Kafka record and is also the shape printed in stdout mode.

```jsonl
{"schema_version":"1.0","stream":"telemetry","meta":{"vehicle_id":"vehicle-001","sequence_id":1,"simulation_run_id":"e7f517bc-efc1-433e-85e4-a5066afe4037","timestamp":"2026-11-28T06:24:39.520Z"},"gps":{"latitude_deg":12.971558,"longitude_deg":77.594604,"speed_mps":1.236469,"heading_deg":89.371632},"can":{"wheel_speed_mps":1.408359,"steering_angle_deg":-0.073601,"yaw_rate_rad_s":0.004436,"longitudinal_accel_mps2":2.359161,"odometer_m":0.508461,"ignition":true}}
{"schema_version":"1.0","stream":"ground_truth","meta":{"vehicle_id":"vehicle-001","sequence_id":1,"simulation_run_id":"e7f517bc-efc1-433e-85e4-a5066afe4037","timestamp":"2026-11-28T06:24:39.520Z"},"gps":{"latitude_deg":12.971600,"longitude_deg":77.594605,"speed_mps":1.447500,"heading_deg":90.0},"can":{"wheel_speed_mps":1.447500,"steering_angle_deg":0.0,"yaw_rate_rad_s":0.0,"longitudinal_accel_mps2":2.2,"odometer_m":0.525563,"ignition":true}}
```
