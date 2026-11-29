# R3GE Integrity replay format

This simulation-only static replay came from the live Condense deployment. It contains the first ten event-time minutes of the Phase 8 capture, in ascending timestamp order with vehicle ID and event ID as tie-breakers. The selection includes the whole fleet and uses time bounds alone. See [manifest.json](manifest.json) for the observed duration, vehicles, injected faults, recovery states and withheld positions.

[session.jsonl](session.jsonl) has one UTF-8 JSON object per line. Version 1 contains these fields.

| Field | Meaning |
| --- | --- |
| `elapsed_s` | Original timestamp minus the window start, in seconds. Events sharing this value are simultaneous at the source timestamp resolution. |
| `fusion` | The original fusion payload. It includes the identity, original timestamp, selected position, heuristic scores, integrity status, engine evidence and explanations. |
| `raw_gps` | The GPS observation from enriched telemetry, or null when unavailable. |
| `physics_position` | The estimated position from the matching physics event, or null. |
| `ground_truth` | The matching simulated position, or null. Use only in replay evaluation. |
| `injected_anomaly` | Simulation label, or null if no matching label exists. |

Use the original fusion `eventId` and `vehicleId` to preserve joins and vehicle histories. A null `fusion.selected_position` is a withheld position. Preserve it as a gap during playback. The file compresses with ordinary HTTP gzip. It contains simulated positions and IDs, with infrastructure connection details and credentials removed.
