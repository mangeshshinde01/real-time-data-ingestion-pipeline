# Real-Time Ingestion Pipeline with Schema Drift Handling

## Objective

Ingest IoT sensor events from a message queue, handle changing payload structures
without downtime, and load analytics-ready records into a warehouse.

## Requirements and where they are met

| Requirement | Implementation | Code |
|---|---|---|
| Streaming consumer | Kafka consumer with manual commits; JSONL file source for local runs | `iot_pipeline/sources.py` |
| Schema drift strategy | Versioned YAML schemas, backward compatibility, aliases, hot reload | `iot_pipeline/schema.py`, `schemas/` |
| Transformation | Flattening, name normalization, type casting, unit conversion, enrichment | `iot_pipeline/transform.py` |
| Micro-batch sink | Transactional, idempotent writes with additive column evolution (SQLite) | `iot_pipeline/warehouse.py` |
| Monitoring and alerting | Drift and quality alerts, Prometheus-format metrics, dead-letter replay | `iot_pipeline/monitoring.py`, `iot_pipeline/pipeline.py` |

## Key design decisions

1. **Backward-compatible versions.** A new schema must still read old payloads, so
   devices on old and new firmware can run side by side.
2. **No silent data loss.** Unknown fields go to an `extra` column and rejected
   messages go to a dead-letter table with the raw payload.
3. **Commit after write.** A crash causes redelivery rather than loss, and
   `event_id` prevents duplicate rows.
4. **One bad message never stops a batch.** Malformed input is rejected
   individually.

## How to run

See `README.md`. Captured output from a local run is in `evidence/`.

## Scope of testing

- Verified: unit and end-to-end tests, and the local demo using the file source
  and SQLite.
- Not verified: a live Kafka broker. The consumer was tested with a fake client;
  the Kafka producer mode and `docker-compose.yml` have not been run.
- SQLite stands in for a production warehouse. Other limitations are listed in
  `README.md`.
