"""Versioned schemas, backward-compatibility rules and hot reload."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path
from typing import Any

import yaml

log = logging.getLogger(__name__)

# Logical type -> Python types allowed for a schema default.
TYPES = {
    "string": (str,),
    "integer": (int,),
    "float": (int, float),
    "boolean": (bool,),
    "timestamp": (str,),
}
CONVERSIONS = {"fahrenheit_to_celsius": lambda f: (f - 32) * 5 / 9}
SYSTEM_COLUMNS = frozenset(
    {
        "event_id",
        "schema_version",
        "event_date",
        "ingested_at",
        "site",
        "device_model",
        "extra",
        "quality_flags",
        "source_topic",
        "source_partition",
        "source_offset",
    }
)
REQUIRED_FIELDS = {"device_id": "string", "event_time": "timestamp"}
_IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*")


class SchemaError(ValueError):
    """A schema file is invalid or breaks compatibility."""


@dataclass(frozen=True)
class Field:
    name: str
    type: str
    required: bool = False
    default: Any = None
    aliases: tuple[tuple[str, str | None], ...] = ()  # (source name, conversion)
    minimum: float | None = None
    maximum: float | None = None

    @property
    def source_names(self) -> dict[str, str | None]:
        return {self.name: None, **dict(self.aliases)}


@dataclass(frozen=True)
class Schema:
    version: int
    fields: tuple[Field, ...]


def _parse_field(spec: dict[str, Any]) -> Field:
    aliases = tuple(
        (a, None) if isinstance(a, str) else (a["name"], a.get("convert"))
        for a in spec.pop("aliases", [])
    )
    field = Field(aliases=aliases, **spec)
    if not _IDENTIFIER.fullmatch(field.name) or field.name in SYSTEM_COLUMNS:
        raise SchemaError(f"invalid or reserved field name: {field.name!r}")
    if field.type not in TYPES:
        raise SchemaError(f"{field.name}: unknown type {field.type!r}")
    if field.default is not None and type(field.default) not in TYPES[field.type]:
        raise SchemaError(f"{field.name}: default does not match type {field.type}")
    for alias, conversion in aliases:
        if not _IDENTIFIER.fullmatch(alias):
            raise SchemaError(f"{field.name}: alias {alias!r} must be snake_case")
        if conversion and (conversion not in CONVERSIONS or field.type != "float"):
            raise SchemaError(f"{field.name}: bad conversion on alias {alias!r}")
    return field


def load_schema(path: Path) -> Schema:
    try:
        document = yaml.safe_load(path.read_text())
        schema = Schema(
            version=int(document["version"]),
            fields=tuple(_parse_field(dict(f)) for f in document["fields"]),
        )
    except SchemaError:
        raise
    except Exception as exc:
        raise SchemaError(f"{path.name}: cannot parse ({exc})") from exc

    names = [name for f in schema.fields for name in f.source_names]
    if len(names) != len(set(names)):
        raise SchemaError(f"{path.name}: a field name or alias is used twice")
    by_name = {f.name: f for f in schema.fields}
    for name, kind in REQUIRED_FIELDS.items():
        field = by_name.get(name)
        if field is None or field.type != kind or not field.required:
            raise SchemaError(f"{path.name}: {name} must be a required {kind}")
    return schema


def compatibility_errors(old: Schema, new: Schema) -> list[str]:
    """BACKWARD compatibility: `new` must accept everything `old` accepted."""
    errors = []
    new_fields = {f.name: f for f in new.fields}
    for before in old.fields:
        after = new_fields.pop(before.name, None)
        if after is None:
            errors.append(f"field {before.name} was removed")
            continue
        widened = (before.type, after.type) == ("integer", "float")
        if before.type != after.type and not widened:
            errors.append(f"{before.name}: type {before.type} -> {after.type}")
        if after.required and not before.required:
            errors.append(f"{before.name}: optional field became required")
        if after.required and before.default is not None and after.default is None:
            errors.append(f"{before.name}: default of a required field was removed")
        if not before.source_names.items() <= after.source_names.items():
            errors.append(f"{before.name}: an alias was removed or changed")
        if after.minimum is not None and (
            before.minimum is None or after.minimum > before.minimum
        ):
            errors.append(f"{before.name}: minimum was tightened")
        if after.maximum is not None and (
            before.maximum is None or after.maximum < before.maximum
        ):
            errors.append(f"{before.name}: maximum was tightened")
    errors += [
        f"new field {f.name} is required but has no default"
        for f in new_fields.values()
        if f.required and f.default is None
    ]
    return errors


class SchemaRegistry:
    """Loads `v*.yaml` files from a directory and picks up new ones at runtime."""

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        self._signature = self._scan()
        self._schemas = self._load()

    @property
    def latest(self) -> Schema:
        return self._schemas[max(self._schemas)]

    def get(self, version: int) -> Schema | None:
        return self._schemas.get(version)

    def columns(self) -> dict[str, str]:
        """Union of all fields over all versions; later versions win."""
        return {
            f.name: f.type
            for version in sorted(self._schemas)
            for f in self._schemas[version].fields
        }

    def reload_if_changed(self) -> str | None:
        """Hot reload. Returns an error and keeps the old schemas if rejected."""
        signature = self._scan()
        if signature == self._signature:
            return None
        self._signature = signature
        try:
            schemas = self._load()
            for version, schema in self._schemas.items():
                if schemas.get(version) != schema:
                    raise SchemaError(f"published version {version} was modified")
        except (SchemaError, OSError) as exc:
            return str(exc)
        self._schemas = schemas
        log.info("schemas reloaded; latest version is %s", self.latest.version)
        return None

    def _scan(self) -> tuple[tuple[str, int, int], ...]:
        return tuple(
            (p.name, p.stat().st_mtime_ns, p.stat().st_size)
            for p in sorted(self.directory.glob("v*.yaml"))
        )

    def _load(self) -> dict[int, Schema]:
        schemas: dict[int, Schema] = {}
        for path in sorted(self.directory.glob("v*.yaml")):
            schema = load_schema(path)
            if schema.version in schemas:
                raise SchemaError(f"duplicate schema version {schema.version}")
            schemas[schema.version] = schema
        if not schemas:
            raise SchemaError(f"no schemas found in {self.directory}")
        ordered = [schemas[v] for v in sorted(schemas)]
        for old, new in pairwise(ordered):
            if errors := compatibility_errors(old, new):
                raise SchemaError(
                    f"v{new.version} is incompatible with v{old.version}: "
                    + "; ".join(errors)
                )
        return schemas
