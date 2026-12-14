"""Turns a raw message into a typed, enriched record or a rejection."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from .schema import CONVERSIONS, Field, Schema, SchemaRegistry
from .sources import Message

INT64 = range(-(2**63), 2**63)
VERSION_KEY = "schema_version"
_CAMEL = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
_SEPARATORS = re.compile(r"[^a-z0-9]+")


class Rejected(ValueError):
    """The message cannot become a valid record."""


@dataclass(frozen=True)
class DriftEvent:
    kind: str  # unknown_field, renamed_field, missing_field, type_change, ...
    field: str
    version: int
    detail: str = ""


@dataclass
class Result:
    message: Message
    record: dict[str, Any] | None = None
    error: str | None = None
    drift: list[DriftEvent] = field(default_factory=list)


def normalize_key(key: str) -> str:
    """`deviceID`, `Device-Id` and `device.id` all become `device_id`."""
    return _SEPARATORS.sub("_", _CAMEL.sub("_", key).lower()).strip("_")


def flatten(payload: Mapping[str, Any], prefix: str = "") -> dict[str, Any]:
    """Flatten nested objects into normalized keys. Collisions are rejected."""
    flat: dict[str, Any] = {}
    for key, value in payload.items():
        name = normalize_key(f"{prefix}{key}") or key
        items = flatten(value, f"{name}_") if isinstance(value, dict) else {name: value}
        if clash := flat.keys() & items.keys():
            raise Rejected(f"ambiguous keys after normalization: {sorted(clash)}")
        flat.update(items)
    return flat


def parse_timestamp(value: Any) -> datetime:
    """ISO 8601 or Unix epoch (seconds or milliseconds), returned in UTC."""
    if isinstance(value, bool):
        raise ValueError("boolean is not a timestamp")
    if isinstance(value, (int, float)):
        seconds = value / 1000 if abs(value) >= 1e11 else value
        return datetime.fromtimestamp(seconds, UTC)
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)  # device clocks are documented as UTC
    return parsed.astimezone(UTC)


def cast(value: Any, kind: str) -> tuple[Any, bool]:
    """Return (typed value, whether the JSON type had to be coerced)."""
    if kind == "string":
        if isinstance(value, (dict, list)):
            raise ValueError("expected a scalar")
        text = value if isinstance(value, str) else json.dumps(value)
        text = text.strip()
        text.encode("utf-8")  # lone surrogates would break the warehouse write
        if not text:
            raise ValueError("empty string")
        return text, not isinstance(value, str)
    if kind == "timestamp":
        return parse_timestamp(value).isoformat(timespec="milliseconds"), False
    if kind == "boolean":
        if isinstance(value, bool):
            return value, False
        lookup = {"true": True, "1": True, "false": False, "0": False}
        return lookup[str(value).strip().lower()], True
    if isinstance(value, bool):
        raise ValueError("boolean is not a number")
    coerced = not isinstance(value, (int, float))
    if kind == "integer":
        number = value if isinstance(value, int) else float(value)
        if isinstance(number, float):
            if not number.is_integer():
                raise ValueError("not a whole number")
            number = int(number)
        if number not in INT64:
            raise ValueError("integer out of range")
        return number, coerced or isinstance(value, float)
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("not a finite number")
    return number, coerced


class Transformer:
    def __init__(
        self,
        registry: SchemaRegistry,
        devices: Mapping[str, Mapping[str, str]] | None = None,
    ) -> None:
        self.registry = registry
        self.devices = devices or {}

    def transform(self, message: Message) -> Result:
        """Never raises for bad input, so one poison message cannot stall a batch."""
        result = Result(message)
        try:
            result.record = self._build(message, result.drift)
        except Rejected as exc:
            result.error = str(exc)
        except (ValueError, RecursionError) as exc:
            result.error = f"malformed payload: {exc}"
        return result

    def _build(self, message: Message, drift: list[DriftEvent]) -> dict[str, Any]:
        payload = json.loads(message.value.decode("utf-8"))
        if not isinstance(payload, dict):
            raise Rejected("payload is not a JSON object")
        flat = flatten(payload)
        schema = self._select_schema(flat.pop(VERSION_KEY, None), drift)

        record: dict[str, Any] = {}
        flags: list[str] = []
        errors: list[str] = []
        extra: dict[str, Any] = {}
        for spec in schema.fields:
            try:
                record[spec.name] = self._extract(
                    spec, flat, schema.version, drift, flags, extra
                )
            except Rejected as exc:
                errors.append(str(exc))

        # Whatever is left is new to us: keep it so nothing is lost.
        for name, value in flat.items():
            safe_name = name.encode("unicode_escape").decode()
            drift.append(
                DriftEvent(
                    "unknown_field", safe_name, schema.version, type(value).__name__
                )
            )
            extra[name] = value
        if errors:
            raise Rejected("; ".join(errors))

        device = self.devices.get(record["device_id"])
        if device is None:
            flags.append("unknown_device")
        identity = f"{record['device_id']}|{record['event_time']}"
        record.update(
            event_id=hashlib.sha256(identity.encode()).hexdigest(),
            schema_version=schema.version,
            event_date=record["event_time"][:10],
            ingested_at=datetime.now(UTC).isoformat(timespec="milliseconds"),
            site=(device or {}).get("site"),
            device_model=(device or {}).get("model"),
            extra=json.dumps(extra, sort_keys=True) if extra else None,
            quality_flags=",".join(flags) or None,
            source_topic=message.topic,
            source_partition=message.partition,
            source_offset=message.offset,
        )
        return record

    def _select_schema(self, declared: Any, drift: list[DriftEvent]) -> Schema:
        latest = self.registry.latest
        if declared is None:
            return latest
        try:
            version, _ = cast(declared, "integer")
        except (ValueError, TypeError) as exc:
            raise Rejected(f"invalid {VERSION_KEY}: {declared!r}") from exc
        if schema := self.registry.get(version):
            return schema
        # Newer firmware than we know about: read it with the latest schema.
        drift.append(DriftEvent("unknown_version", VERSION_KEY, version))
        return latest

    def _extract(
        self,
        spec: Field,
        flat: dict[str, Any],
        version: int,
        drift: list[DriftEvent],
        flags: list[str],
        extra: dict[str, Any],
    ) -> Any:
        """Consume one field from `flat`, applying aliases, casts and range checks."""
        present = [n for n in spec.source_names if flat.get(n) is not None]
        for name in spec.source_names:
            if name in flat and flat[name] is None:
                del flat[name]
        if not present:
            if spec.default is not None:
                return spec.default
            if spec.required:
                raise Rejected(f"{spec.name}: required field is missing")
            drift.append(DriftEvent("missing_field", spec.name, version))
            return None

        source = present[0]  # canonical name first; other duplicates go to `extra`
        raw = flat.pop(source)
        if source != spec.name:
            drift.append(DriftEvent("renamed_field", spec.name, version, source))
        try:
            value, coerced = cast(raw, spec.type)
            if conversion := spec.source_names[source]:
                value = CONVERSIONS[conversion](value)
        except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
            drift.append(
                DriftEvent("type_change", spec.name, version, type(raw).__name__)
            )
            return self._invalid(
                spec, source, raw, f"cannot cast ({exc})", flags, extra
            )
        if coerced:
            drift.append(
                DriftEvent("type_coerced", spec.name, version, type(raw).__name__)
            )
        if (spec.minimum is not None and value < spec.minimum) or (
            spec.maximum is not None and value > spec.maximum
        ):
            return self._invalid(spec, source, raw, "out of range", flags, extra)
        return value

    @staticmethod
    def _invalid(
        spec: Field,
        source: str,
        raw: Any,
        reason: str,
        flags: list[str],
        extra: dict[str, Any],
    ) -> None:
        """Bad required values reject the record; bad optional ones are nulled."""
        if spec.required:
            raise Rejected(f"{spec.name}: {reason}")
        flags.append(f"invalid:{spec.name}")
        extra[source] = raw
        return None
