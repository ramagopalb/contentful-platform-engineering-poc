"""
Platform Monitor Module — Contentful Data Platform POC
Kubernetes cluster monitoring, pod health checks, performance metrics, alerting.
"""
from __future__ import annotations
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
from enum import Enum


class PodPhase(Enum):
    PENDING = "Pending"
    RUNNING = "Running"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    UNKNOWN = "Unknown"


@dataclass
class PodStatus:
    name: str
    namespace: str
    phase: PodPhase
    ready: bool
    restarts: int
    cpu_millicores: float
    memory_mib: float
    node: str = "node-1"

    @property
    def is_healthy(self) -> bool:
        return self.phase == PodPhase.RUNNING and self.ready and self.restarts < 5


@dataclass
class NodeMetrics:
    name: str
    cpu_capacity_millicores: float
    cpu_used_millicores: float
    memory_capacity_mib: float
    memory_used_mib: float

    @property
    def cpu_pct(self) -> float:
        if self.cpu_capacity_millicores == 0:
            return 0.0
        return self.cpu_used_millicores / self.cpu_capacity_millicores * 100

    @property
    def memory_pct(self) -> float:
        if self.memory_capacity_mib == 0:
            return 0.0
        return self.memory_used_mib / self.memory_capacity_mib * 100


class ClusterSnapshot:
    """In-memory representation of a K8s cluster state."""

    def __init__(self, cluster_name: str):
        self.cluster_name = cluster_name
        self._pods: Dict[str, PodStatus] = {}
        self._nodes: Dict[str, NodeMetrics] = {}
        self.snapshot_ts: float = time.time()

    def add_pod(self, pod: PodStatus) -> None:
        self._pods[f"{pod.namespace}/{pod.name}"] = pod

    def add_node(self, node: NodeMetrics) -> None:
        self._nodes[node.name] = node

    def unhealthy_pods(self) -> List[PodStatus]:
        return [p for p in self._pods.values() if not p.is_healthy]

    def pods_in_namespace(self, ns: str) -> List[PodStatus]:
        return [p for p in self._pods.values() if p.namespace == ns]

    def cluster_cpu_pct(self) -> float:
        if not self._nodes:
            return 0.0
        total_cap = sum(n.cpu_capacity_millicores for n in self._nodes.values())
        total_used = sum(n.cpu_used_millicores for n in self._nodes.values())
        return total_used / total_cap * 100 if total_cap else 0.0

    def cluster_memory_pct(self) -> float:
        if not self._nodes:
            return 0.0
        total_cap = sum(n.memory_capacity_mib for n in self._nodes.values())
        total_used = sum(n.memory_used_mib for n in self._nodes.values())
        return total_used / total_cap * 100 if total_cap else 0.0

    @property
    def pod_count(self) -> int:
        return len(self._pods)

    @property
    def node_count(self) -> int:
        return len(self._nodes)


@dataclass
class MonitorAlert:
    alert_name: str
    severity: str
    message: str
    labels: Dict[str, str] = field(default_factory=dict)
    fired_at: float = field(default_factory=time.time)


class PlatformMonitor:
    """Evaluates cluster health and fires structured alerts."""

    def __init__(self):
        self._alert_history: List[MonitorAlert] = []

    def check(self, snapshot: ClusterSnapshot) -> List[MonitorAlert]:
        alerts: List[MonitorAlert] = []

        # Unhealthy pods
        bad_pods = snapshot.unhealthy_pods()
        if bad_pods:
            alerts.append(
                MonitorAlert(
                    alert_name="UnhealthyPods",
                    severity="warning",
                    message=f"{len(bad_pods)} pod(s) not ready in cluster {snapshot.cluster_name}",
                    labels={"cluster": snapshot.cluster_name},
                )
            )

        # CPU saturation
        if snapshot.cluster_cpu_pct() > 85:
            alerts.append(
                MonitorAlert(
                    alert_name="HighCPUUsage",
                    severity="critical",
                    message=f"Cluster CPU at {snapshot.cluster_cpu_pct():.1f}%",
                    labels={"cluster": snapshot.cluster_name},
                )
            )

        # Memory saturation
        if snapshot.cluster_memory_pct() > 85:
            alerts.append(
                MonitorAlert(
                    alert_name="HighMemoryUsage",
                    severity="critical",
                    message=f"Cluster memory at {snapshot.cluster_memory_pct():.1f}%",
                    labels={"cluster": snapshot.cluster_name},
                )
            )

        self._alert_history.extend(alerts)
        return alerts

    @property
    def alert_history(self) -> List[MonitorAlert]:
        return list(self._alert_history)

    def alerts_by_severity(self, severity: str) -> List[MonitorAlert]:
        return [a for a in self._alert_history if a.severity == severity]
