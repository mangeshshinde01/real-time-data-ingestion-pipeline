"""Command line entry point: `python -m iot_pipeline {run,replay,check,status}`."""

from __future__ import annotations

import argparse
import logging
import os
import signal
from pathlib import Path
from threading import Event

import yaml

from .monitoring import Monitor, log_notifier, webhook_notifier
from .pipeline import BatchPolicy, Pipeline, replay_dead_letters
from .schema import SchemaRegistry
from .sources import FileSource, KafkaSource, Source
from .transform import Transformer
from .warehouse import SQLiteWarehouse


def build_source(config: dict) -> Source:
    if config["type"] == "file":
        return FileSource(config["path"], config["checkpoint"])
    if config["type"] == "kafka":
        return KafkaSource(config["topic"], config["settings"])
    raise ValueError(f"unknown source type: {config['type']}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="iot_pipeline")
    parser.add_argument("command", choices=["run", "replay", "check", "status"])
    parser.add_argument("--config", default="config/local.yaml")
    parser.add_argument("--drain", action="store_true", help="exit when caught up")
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    config = yaml.safe_load(Path(args.config).read_text())
    registry = SchemaRegistry(config["schema_dir"])  # validates compatibility
    if args.command == "check":
        print(f"schemas OK; latest version is {registry.latest.version}")
        return

    Path(config["warehouse"]).parent.mkdir(parents=True, exist_ok=True)
    warehouse = SQLiteWarehouse(config["warehouse"])
    devices = yaml.safe_load(Path(config["devices"]).read_text())
    transformer = Transformer(registry, devices)
    try:
        if args.command == "replay":
            recovered, failing = replay_dead_letters(transformer, warehouse)
            print(f"recovered={recovered} still_failing={failing}")
        elif args.command == "status":
            for table in ("readings", "dead_letter", "schema_events"):
                print(table, warehouse.query(f"SELECT COUNT(*) FROM {table}")[0][0])
            for row in warehouse.query("SELECT * FROM schema_events"):
                print("  drift:", row[:4])
        else:
            notifiers = [log_notifier]
            if url := os.environ.get("ALERT_WEBHOOK_URL"):
                notifiers.append(webhook_notifier(url))
            source = build_source(config["source"])
            stop = Event()
            for signum in (signal.SIGINT, signal.SIGTERM):
                signal.signal(signum, lambda *_: stop.set())
            try:
                Pipeline(
                    source,
                    transformer,
                    warehouse,
                    Monitor(notifiers, config.get("metrics_path")),
                    BatchPolicy(**config.get("batch", {})),
                ).run(stop, drain=args.drain)
            finally:
                source.close()
    finally:
        warehouse.close()


if __name__ == "__main__":
    main()
