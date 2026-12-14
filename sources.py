"""Message sources: Kafka for deployment, a JSONL file for local runs."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Message:
    topic: str
    partition: int
    offset: int
    value: bytes


class Source(Protocol):
    def poll(self, max_messages: int, timeout: float) -> list[Message]: ...

    def commit(self, messages: Sequence[Message]) -> None:
        """Mark messages as processed. Call only after they are durably stored."""

    def close(self) -> None: ...


class FileSource:
    """Treats an append-only JSONL file as a single-partition topic.

    The offset of a message is the byte position where its line starts.
    """

    def __init__(self, path: str | Path, checkpoint: str | Path) -> None:
        self.path = Path(path)
        self.checkpoint = Path(checkpoint)
        self._position = (
            json.loads(self.checkpoint.read_text())["next_offset"]
            if self.checkpoint.exists()
            else 0
        )

    def poll(self, max_messages: int, timeout: float) -> list[Message]:
        batch: list[Message] = []
        with self.path.open("rb") as handle:
            handle.seek(self._position)
            while len(batch) < max_messages:
                line = handle.readline()
                # A line without a newline is still being written; leave it.
                if not line.endswith(b"\n"):
                    break
                value = line.rstrip(b"\r\n")
                batch.append(Message(self.path.name, 0, self._position, value))
                self._position = handle.tell()
        return batch

    def commit(self, messages: Sequence[Message]) -> None:
        if not messages:
            return
        temp = self.checkpoint.with_suffix(".tmp")
        # Everything returned by poll() so far belongs to the committed batches.
        temp.write_text(json.dumps({"next_offset": self._position}))
        os.replace(temp, self.checkpoint)  # atomic

    def close(self) -> None:
        pass


class KafkaSource:
    """Kafka consumer with manual commits (at-least-once delivery)."""

    def __init__(
        self,
        topic: str,
        settings: dict[str, Any],
        consumer: Any = None,
        partition_factory: Any = None,
    ) -> None:
        if consumer is None or partition_factory is None:
            from confluent_kafka import Consumer, TopicPartition

            consumer = consumer or Consumer(
                {
                    "auto.offset.reset": "earliest",
                    **settings,
                    "enable.auto.commit": False,
                }
            )
            partition_factory = partition_factory or TopicPartition
        self._consumer = consumer
        self._partition = partition_factory
        self._consumer.subscribe([topic])

    def poll(self, max_messages: int, timeout: float) -> list[Message]:
        batch = []
        for record in self._consumer.consume(max_messages, timeout):
            error = record.error()
            if error is not None:
                if error.fatal():
                    raise RuntimeError(f"fatal Kafka error: {error}")
                log.warning("Kafka error: %s", error)
                continue
            batch.append(
                Message(
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.value() or b"",
                )
            )
        return batch

    def commit(self, messages: Sequence[Message]) -> None:
        latest: dict[tuple[str, int], int] = {}
        for message in messages:
            key = (message.topic, message.partition)
            latest[key] = max(message.offset, latest.get(key, -1))
        if not latest:
            return
        # Kafka expects the offset of the *next* record to read.
        offsets = [self._partition(t, p, o + 1) for (t, p), o in latest.items()]
        try:
            self._consumer.commit(offsets=offsets, asynchronous=False)
        except Exception:
            # E.g. a rebalance. Redelivery is harmless because writes are idempotent.
            log.warning("offset commit failed; batch may be redelivered", exc_info=True)

    def close(self) -> None:
        self._consumer.close()
