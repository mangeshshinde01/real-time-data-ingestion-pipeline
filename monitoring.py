"""Metrics and alerting."""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from collections import Counter
from collections.abc import Callable
from pathlib import Path

log = logging.getLogger(__name__)

Notifier = Callable[[dict[str, str]], None]


def log_notifier(alert: dict[str, str]) -> None:
    level = logging.ERROR if alert["severity"] == "critical" else logging.WARNING
    log.log(level, "ALERT %s", json.dumps(alert))


def webhook_notifier(url: str) -> Notifier:
    def send(alert: dict[str, str]) -> None:
        body = json.dumps({"text": f"[{alert['severity']}] {alert['message']}"})
        request = urllib.request.Request(
            url, body.encode(), {"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=5):
            pass

    return send


class Monitor:
    """Counts events, fans out alerts and exports Prometheus text metrics."""

    def __init__(
        self,
        notifiers: list[Notifier] | None = None,
        metrics_path: str | Path | None = None,
    ) -> None:
        self.counters: Counter[str] = Counter()
        self.notifiers = notifiers or [log_notifier]
        self.metrics_path = Path(metrics_path) if metrics_path else None

    def count(self, name: str, amount: int = 1) -> None:
        self.counters[name] += amount

    def alert(self, severity: str, message: str) -> None:
        self.count("alerts_total")
        for notify in self.notifiers:
            try:
                notify({"severity": severity, "message": message})
            except Exception:  # alerting must never take the pipeline down
                log.exception("alert delivery failed")

    def flush(self) -> None:
        if not self.metrics_path:
            return
        text = "".join(f"iot_{k} {v}\n" for k, v in sorted(self.counters.items()))
        temp = self.metrics_path.with_suffix(".tmp")
        temp.write_text(text)
        os.replace(temp, self.metrics_path)
