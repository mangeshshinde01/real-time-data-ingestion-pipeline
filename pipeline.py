"""Micro-batch loop: poll, transform, write, then commit."""

from __future__ import annotations

import logging
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from threading import Event

from .monitoring import Monitor
from .sources import Message, Source
from .transform import DriftEvent, Result, Transformer
from .warehouse import SQLiteWarehouse

log = logging.getLogger(__name__)

BREAKING_DRIFT = {"type_change", "unknown_version"}
INFORMATIONAL_DRIFT = {"renamed_field"}


@dataclass(frozen=True)
class BatchPolicy:
    batch_size: int = 500
    max_wait_seconds: float = 5.0
    max_write_attempts: int = 5
    # Alert when more than these fractions of a batch are rejected or flagged.
    max_reject_ratio: float = 0.05
    max_flagged_ratio: float = 0.20


class Pipeline:
    def __init__(
        self,
        source: Source,
        transformer: Transformer,
        warehouse: SQLiteWarehouse,
        monitor: Monitor,
        policy: BatchPolicy = BatchPolicy(),
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.source = source
        self.transformer = transformer
        self.warehouse = warehouse
        self.monitor = monitor
        self.policy = policy
        self._sleep = sleep
        warehouse.ensure_columns(transformer.registry.columns())

    def run(self, stop: Event, drain: bool = False) -> None:
        """Process until `stop` is set, or until the source is empty if `drain`."""
        while not stop.is_set():
            if not self.run_once() and drain:
                break

    def run_once(self) -> int:
        self._reload_schemas()
        messages = self._collect()
        if not messages:
            return 0
        started = time.monotonic()
        results = [self.transformer.transform(m) for m in messages]
        new_drift = self._write(results)
        # Commit only after the warehouse transaction has succeeded.
        self.source.commit(messages)
        self._observe(results, new_drift)
        log.info(
            "batch of %d processed in %.2fs", len(messages), time.monotonic() - started
        )
        return len(messages)

    def _collect(self) -> list[Message]:
        """Gather a batch, bounded by size and by time."""
        messages: list[Message] = []
        deadline = time.monotonic() + self.policy.max_wait_seconds
        while len(messages) < self.policy.batch_size:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            chunk = self.source.poll(
                self.policy.batch_size - len(messages), min(remaining, 1.0)
            )
            if not chunk:
                break
            messages += chunk
        if not messages:
            self._sleep(0.2)  # avoid spinning on sources that return immediately
        return messages

    def _reload_schemas(self) -> None:
        registry = self.transformer.registry
        if error := registry.reload_if_changed():
            self.monitor.alert("critical", f"schema update rejected: {error}")
        self.warehouse.ensure_columns(registry.columns())

    def _write(self, results: list[Result]) -> list[DriftEvent]:
        for attempt in range(1, self.policy.max_write_attempts + 1):
            try:
                return self.warehouse.write_batch(results)
            except sqlite3.OperationalError as exc:  # transient: locked, disk, I/O
                self.monitor.count("write_failures_total")
                if attempt == self.policy.max_write_attempts:
                    self.monitor.alert("critical", f"warehouse write failed: {exc}")
                    self.monitor.flush()
                    raise  # offsets stay uncommitted, so a restart replays the batch
                self._sleep(min(2 ** (attempt - 1), 30))
        raise ValueError("max_write_attempts must be at least 1")

    def _observe(self, results: list[Result], new_drift: list[DriftEvent]) -> None:
        total = len(results)
        rejected = sum(1 for r in results if r.error)
        flagged = sum(1 for r in results if r.record and r.record["quality_flags"])
        self.monitor.count("messages_total", total)
        self.monitor.count("rejected_total", rejected)
        self.monitor.count("flagged_total", flagged)

        for event in new_drift:
            self.monitor.count("schema_drift_total")
            if event.kind not in INFORMATIONAL_DRIFT:
                self.monitor.alert(
                    "critical" if event.kind in BREAKING_DRIFT else "warning",
                    f"schema drift: {event.kind} field={event.field} "
                    f"version={event.version} {event.detail}".rstrip(),
                )
        if rejected / total > self.policy.max_reject_ratio:
            example = next(r.error for r in results if r.error)
            self.monitor.alert(
                "critical", f"{rejected}/{total} messages rejected, e.g. {example}"
            )
        if flagged / total > self.policy.max_flagged_ratio:
            self.monitor.alert("warning", f"{flagged}/{total} records quality-flagged")
        self.monitor.flush()


def replay_dead_letters(
    transformer: Transformer, warehouse: SQLiteWarehouse
) -> tuple[int, int]:
    """Re-process rejects after a schema fix. Returns (recovered, still failing)."""
    warehouse.ensure_columns(transformer.registry.columns())
    results = [transformer.transform(Message(*row)) for row in warehouse.dead_letters()]
    recovered = [r for r in results if r.record]
    warehouse.recover(recovered)
    return len(recovered), len(results) - len(recovered)
