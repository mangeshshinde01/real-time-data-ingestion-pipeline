# IoT ingestion pipeline with schema drift handling

Consumes JSON telemetry from Kafka (or a local JSONL file), validates it against
versioned schemas, and loads micro-batches into a warehouse (SQLite).

```
Kafka / JSONL -> micro-batch -> transform -> one transaction -> commit offsets
                                   |            |- readings       (analytics-ready)
                      schemas/v*.yaml           |- dead_letter    (raw rejects)
                      (hot reloaded)            |- schema_events  (drift history)
                                                '-> alerts + metrics
```

## Quick start (no broker needed)

Requires Python 3.11+.

```bash
pip install -r requirements-dev.txt
python -m pytest
python scripts/produce.py                 # 1,000 events from three firmware versions
python -m iot_pipeline run --drain
python -m iot_pipeline status
```

To start the demo over, delete `data/` and `schemas/v3.yaml`.

### Schema upgrade without downtime

```bash
python -m iot_pipeline run                # terminal 1: leave running
cp examples/v3.yaml schemas/              # terminal 2: no restart needed
python scripts/produce.py --start 2026-12-02   # new events, not duplicates
```

## With Kafka

```bash
docker compose up -d
python -m iot_pipeline run --config config/kafka.yaml
python scripts/produce.py --kafka localhost:9092
```

Set `ALERT_WEBHOOK_URL` to send alerts to a Slack-compatible webhook.

## Schema strategy

Each `schemas/vN.yaml` is a complete, immutable definition. A new version must be
**backward compatible** with the previous one: no removed fields or aliases, no
tightened ranges, no new required field without a default, and the only allowed
type change is integer to float. Check before deploying with
`python -m iot_pipeline check`. An incompatible file added at runtime is refused,
the old schemas stay active and a critical alert is raised.

| Drift in the payload | Behaviour | Alert |
|---|---|---|
| Renamed, nested or camelCase key | Normalized and mapped through aliases | none (recorded) |
| New unknown field | Kept in the `extra` JSON column | warning |
| Optional field disappears | NULL (or default) | warning |
| Number sent as string | Cast | warning |
| Uncastable type, optional field | NULL, flagged, raw value in `extra` | critical |
| Uncastable or missing required field | Dead-lettered | critical via reject ratio or type change |
| Unregistered `schema_version` | Read with latest schema | critical |
| Unit change (`temp_f`) | Converted to Celsius | none (recorded) |

Payloads without `schema_version` are read with the latest schema. Each kind of
drift is alerted once, when first seen, and remembered across restarts.

After fixing a schema (for example adding an alias for a renamed `device_id`),
run `python -m iot_pipeline replay` to recover dead-lettered messages.

## Data quality

- Type casting, finite-number and integer-size checks, range checks.
- Alerts when over 5% of a batch is rejected or over 20% is flagged (configurable
  under `batch:` as `max_reject_ratio` and `max_flagged_ratio`).
- Counters are written in Prometheus text format to `data/metrics.prom`, for the
  node exporter textfile collector.

## Delivery guarantees

Offsets are committed only after the warehouse transaction succeeds
(at-least-once). `event_id` is a hash of device and event time, so redelivery does
not create duplicate rows. Warehouse errors are retried with exponential backoff;
if they persist, the process exits without committing, so run it under a
supervisor that restarts it.

## Limitations

- SQLite is a stand-in warehouse and supports one writer. For Snowflake, BigQuery,
  Redshift or DuckDB, replace `SQLiteWarehouse` (same methods, MERGE on `event_id`)
  and its retried exception type in `pipeline.py`.
- Two readings from one device with the same millisecond are treated as duplicates.
- `replay` recovers dead letters only. Values already stored in `extra` are not
  backfilled into new columns.
- Version immutability is enforced on hot reload, not across restarts. Enforce it
  in code review or CI.
- `extra` keys are normalized names. Devices that use IDs as JSON keys would
  produce many drift events.
- An alert is lost if the process dies between the write and the notification;
  the drift itself stays in `schema_events`.
