"""
Pipeline Automation Module — Contentful Data Platform POC
ETL pipeline framework, pipeline monitoring and alerting.
"""
from __future__ import annotations
import time
import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional

logger = logging.getLogger(__name__)


@dataclass
class PipelineMetrics:
    records_in: int = 0
    records_out: int = 0
    records_dropped: int = 0
    errors: int = 0
    duration_ms: float = 0.0

    @property
    def throughput(self) -> float:
        if self.duration_ms == 0:
            return 0.0
        return self.records_out / (self.duration_ms / 1000)

    @property
    def success_rate(self) -> float:
        if self.records_in == 0:
            return 1.0
        return self.records_out / self.records_in


class ExtractStep:
    """Simulated data source extraction."""

    def __init__(self, source: str, batch_size: int = 100):
        self.source = source
        self.batch_size = batch_size

    def extract(self, data: Iterable[Any]) -> List[Any]:
        return list(data)[: self.batch_size]


class TransformStep:
    """Apply a sequence of transformations to records."""

    def __init__(self, transforms: List[Callable[[Any], Any]]):
        self.transforms = transforms

    def transform(self, records: List[Any]) -> tuple[List[Any], int]:
        out, dropped = [], 0
        for rec in records:
            try:
                current = rec
                for fn in self.transforms:
                    current = fn(current)
                out.append(current)
            except Exception:
                dropped += 1
        return out, dropped


class LoadStep:
    """Simulated data sink."""

    def __init__(self, sink: str):
        self.sink = sink
        self._loaded: List[Any] = []

    def load(self, records: List[Any]) -> int:
        self._loaded.extend(records)
        return len(records)

    @property
    def stored(self) -> List[Any]:
        return list(self._loaded)


class ETLPipeline:
    """End-to-end ETL pipeline with metrics collection."""

    def __init__(
        self,
        name: str,
        extract: ExtractStep,
        transform: TransformStep,
        load: LoadStep,
    ):
        self.name = name
        self.extract = extract
        self.transform = transform
        self.load = load
        self.metrics = PipelineMetrics()

    def run(self, source_data: Iterable[Any]) -> PipelineMetrics:
        start = time.monotonic()
        raw = self.extract.extract(source_data)
        self.metrics.records_in = len(raw)
        transformed, dropped = self.transform.transform(raw)
        self.metrics.records_dropped = dropped
        loaded = self.load.load(transformed)
        self.metrics.records_out = loaded
        self.metrics.duration_ms = (time.monotonic() - start) * 1000
        return self.metrics


@dataclass
class AlertRule:
    name: str
    condition: Callable[[PipelineMetrics], bool]
    severity: str = "warning"


class PipelineMonitor:
    """Monitor pipeline metrics and fire alerts."""

    def __init__(self):
        self._rules: List[AlertRule] = []
        self._alerts: List[Dict[str, Any]] = []

    def add_rule(self, rule: AlertRule) -> "PipelineMonitor":
        self._rules.append(rule)
        return self

    def evaluate(self, pipeline_name: str, metrics: PipelineMetrics) -> List[Dict[str, Any]]:
        fired: List[Dict[str, Any]] = []
        for rule in self._rules:
            if rule.condition(metrics):
                alert = {
                    "pipeline": pipeline_name,
                    "rule": rule.name,
                    "severity": rule.severity,
                    "ts": time.time(),
                }
                self._alerts.append(alert)
                fired.append(alert)
        return fired

    @property
    def all_alerts(self) -> List[Dict[str, Any]]:
        return list(self._alerts)


def build_default_monitor() -> PipelineMonitor:
    monitor = PipelineMonitor()
    monitor.add_rule(
        AlertRule(
            name="low_success_rate",
            condition=lambda m: m.success_rate < 0.9,
            severity="critical",
        )
    )
    monitor.add_rule(
        AlertRule(
            name="high_drop_rate",
            condition=lambda m: m.records_in > 0 and m.records_dropped / m.records_in > 0.1,
            severity="warning",
        )
    )
    monitor.add_rule(
        AlertRule(
            name="slow_pipeline",
            condition=lambda m: m.duration_ms > 30_000,
            severity="warning",
        )
    )
    return monitor
