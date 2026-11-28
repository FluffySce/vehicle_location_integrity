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
