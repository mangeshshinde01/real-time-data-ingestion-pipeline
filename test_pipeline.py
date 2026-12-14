import json
import shutil
import sqlite3
from pathlib import Path

import pytest

from iot_pipeline.monitoring import Monitor
from iot_pipeline.pipeline import BatchPolicy, Pipeline, replay_dead_letters
from iot_pipeline.schema import SchemaError, SchemaRegistry
from iot_pipeline.sources import FileSource, KafkaSource, Message
from iot_pipeline.transform import Transformer
from iot_pipeline.warehouse import SQLiteWarehouse

SCHEMAS = Path(__file__).parents[1] / "schemas"
BASE = {"device_id": "sensor-001", "ts": "2026-12-01T10:00:00Z"}


def message(payload, offset=0):
    value = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    return Message("test", 0, offset, value)


@pytest.fixture
def schema_dir(tmp_path):
    return Path(shutil.copytree(SCHEMAS, tmp_path / "schemas"))


@pytest.fixture
def transformer(schema_dir):
    devices = {"sensor-001": {"site": "pune", "model": "TH-100"}}
    return Transformer(SchemaRegistry(schema_dir), devices)


@pytest.fixture
def alerts():
    return []


def make_pipeline(tmp_path, transformer, alerts, payloads, **kwargs):
    events = tmp_path / "events.jsonl"
    events.write_bytes(b"".join(message(p).value + b"\n" for p in payloads))
    return Pipeline(
        FileSource(events, tmp_path / "checkpoint.json"),
        transformer,
        SQLiteWarehouse(tmp_path / "warehouse.db"),
        Monitor([alerts.append], tmp_path / "metrics.prom"),
        sleep=lambda _: None,
        **kwargs,
    )


def write_v3(schema_dir, extra_field):
    v2 = (schema_dir / "v2.yaml").read_text().replace("version: 2", "version: 3")
    (schema_dir / "v3.yaml").write_text(f"{v2}  - {extra_field}\n")


def test_normalizes_nested_camel_case_casts_and_enriches(transformer):
    record = transformer.transform(
        message(
            {
                "deviceID": "sensor-001",
                "eventTime": 1764583200000,
                "readings": {"temperatureC": "21.5"},
            }
        )
    ).record
    assert record["device_id"] == "sensor-001"
    assert record["temperature_c"] == 21.5
    assert record["event_time"] == "2025-12-01T10:00:00.000+00:00"
    assert record["site"] == "pune"


def test_converts_units(transformer):
    record = transformer.transform(message(BASE | {"temp_f": 212})).record
    assert record["temperature_c"] == 100


def test_unknown_fields_and_versions_are_preserved_and_reported(transformer):
    result = transformer.transform(
        message(BASE | {"schema_version": 9, "vibration": 1.2})
    )
    assert json.loads(result.record["extra"]) == {"vibration": 1.2}
    kinds = {(e.kind, e.field) for e in result.drift}
    assert ("unknown_version", "schema_version") in kinds
    assert ("unknown_field", "vibration") in kinds


def test_bad_optional_value_is_nulled_and_flagged(transformer):
    record = transformer.transform(message(BASE | {"temp": "hot"})).record
    assert record["temperature_c"] is None
    assert record["quality_flags"] == "invalid:temperature_c"
    assert json.loads(record["extra"]) == {"temp": "hot"}


@pytest.mark.parametrize(
    "payload",
    [
        b"not json",
        b"\xff\xfe",
        b"[1, 2]",
        b"",
        b"[" * 100_000,
        {"ts": BASE["ts"]},
        BASE | {"ts": 1e30},
        BASE | {"device_id": "\ud800"},
        BASE | {"deviceId": "other"},
        BASE | {"schema_version": "latest"},
    ],
)
def test_poison_messages_are_rejected_not_raised(transformer, payload):
    result = transformer.transform(message(payload))
    assert result.record is None
    assert result.error


@pytest.mark.parametrize("bad", [10**30, float("nan"), True, 50.5])
def test_unsafe_numbers_never_reach_the_warehouse(transformer, bad):
    record = transformer.transform(message(BASE | {"battery": bad})).record
    assert record["battery_pct"] is None


@pytest.mark.parametrize(
    "field",
    [
        "{name: pressure, type: float, required: true}",
        "{name: event_id, type: string}",
        "{name: 'x; DROP TABLE readings', type: string}",
    ],
)
def test_incompatible_or_unsafe_schema_is_refused(schema_dir, field):
    write_v3(schema_dir, field)
    with pytest.raises(SchemaError):
        SchemaRegistry(schema_dir)


def test_hostile_input_survives_the_warehouse_write(tmp_path, transformer, alerts):
    payloads = [
        b"\xff",
        BASE | {"\ud800": 1, "temp": "\ud800", "battery": 10**30},
        BASE | {"schema_version": 10**30},
        BASE | {"device_id": "\ud800"},
    ]
    pipeline = make_pipeline(tmp_path, transformer, alerts, payloads)
    assert pipeline.run_once() == len(payloads)


def test_restart_resumes_after_last_commit(tmp_path, transformer, alerts):
    later = BASE | {"ts": "2026-12-01T10:00:01Z"}
    policy = BatchPolicy(batch_size=1)
    first = make_pipeline(tmp_path, transformer, alerts, [BASE, later], policy=policy)
    first.run_once()
    second = make_pipeline(tmp_path, transformer, alerts, [BASE, later], policy=policy)
    assert second.run_once() == 1
    assert second.run_once() == 0
    assert second.warehouse.query("SELECT COUNT(*) FROM readings") == [(2,)]


def test_end_to_end_is_idempotent(tmp_path, transformer, alerts):
    payloads = [BASE | {"temp": 20}, BASE | {"temp": 20}, b"broken"]
    pipeline = make_pipeline(tmp_path, transformer, alerts, payloads)
    assert pipeline.run_once() == 3
    assert pipeline.warehouse.query("SELECT COUNT(*) FROM readings") == [(1,)]
    assert pipeline.warehouse.query("SELECT COUNT(*) FROM dead_letter") == [(1,)]
    assert any("rejected" in a["message"] for a in alerts)
    assert "iot_messages_total 3" in (tmp_path / "metrics.prom").read_text()

    (tmp_path / "checkpoint.json").unlink()  # simulate redelivery
    redelivered = make_pipeline(tmp_path, transformer, alerts, payloads)
    alerts.clear()
    redelivered.run_once()
    assert redelivered.warehouse.query("SELECT COUNT(*) FROM readings") == [(1,)]
    assert not any("drift" in a["message"] for a in alerts)  # already known


def test_failed_write_does_not_commit(tmp_path, transformer, alerts, monkeypatch):
    pipeline = make_pipeline(
        tmp_path, transformer, alerts, [BASE], policy=BatchPolicy(max_write_attempts=2)
    )

    def locked(_):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(pipeline.warehouse, "write_batch", locked)
    with pytest.raises(sqlite3.OperationalError):
        pipeline.run_once()
    assert not (tmp_path / "checkpoint.json").exists()
    assert pipeline.monitor.counters["write_failures_total"] == 2


def test_hot_reload_then_replay_recovers_rejects(
    tmp_path, schema_dir, transformer, alerts
):
    # New firmware renames device_id, so its messages are rejected at first.
    payload = {"hw_serial": "sensor-001", "ts": BASE["ts"], "co2": 400}
    pipeline = make_pipeline(tmp_path, transformer, alerts, [payload])
    pipeline.run_once()

    v3 = (schema_dir / "v2.yaml").read_text().replace("version: 2", "version: 3")
    v3 = v3.replace("[device, sensor_id]", "[device, sensor_id, hw_serial]")
    (schema_dir / "v3.yaml").write_text(v3 + "  - {name: co2, type: integer}\n")
    pipeline.run_once()  # picks up v3 without a restart

    assert transformer.registry.latest.version == 3
    assert replay_dead_letters(transformer, pipeline.warehouse) == (1, 0)
    assert pipeline.warehouse.query("SELECT device_id, co2 FROM readings") == [
        ("sensor-001", 400)
    ]


def test_bad_hot_reload_keeps_old_schema_and_alerts_once(
    tmp_path, schema_dir, transformer, alerts
):
    pipeline = make_pipeline(tmp_path, transformer, alerts, [])
    write_v3(schema_dir, "{name: pressure, type: float, required: true}")
    pipeline.run_once()
    pipeline.run_once()
    assert transformer.registry.latest.version == 2
    assert [a["severity"] for a in alerts] == ["critical"]


def test_file_source_waits_for_complete_lines(tmp_path):
    events = tmp_path / "events.jsonl"
    events.write_bytes(b"one\ntw")
    source = FileSource(events, tmp_path / "checkpoint.json")
    assert [m.value for m in source.poll(10, 0)] == [b"one"]
    with events.open("ab") as handle:
        handle.write(b"o\n")
    assert [m.value for m in source.poll(10, 0)] == [b"two"]


class FakeRecord:
    def __init__(self, partition, offset):
        self._partition, self._offset = partition, offset

    def error(self):
        return None

    def topic(self):
        return "t"

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return b"{}"


class FakeConsumer:
    committed = None

    def subscribe(self, topics):
        self.topics = topics

    def consume(self, count, timeout):
        return [FakeRecord(0, 4), FakeRecord(1, 9), FakeRecord(0, 5)]

    def commit(self, offsets, asynchronous):
        self.committed = offsets


def test_kafka_commits_next_offset_per_partition():
    consumer = FakeConsumer()
    source = KafkaSource("t", {}, consumer, lambda *args: args)
    source.commit(source.poll(10, 0))
    assert sorted(consumer.committed) == [("t", 0, 6), ("t", 1, 10)]
