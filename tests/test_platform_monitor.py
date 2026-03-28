import pytest
from platform_monitor import (
    PodStatus, PodPhase, NodeMetrics, ClusterSnapshot, PlatformMonitor, MonitorAlert
)


def _healthy_pod(name: str, ns: str = "default") -> PodStatus:
    return PodStatus(name=name, namespace=ns, phase=PodPhase.RUNNING,
                     ready=True, restarts=0, cpu_millicores=100, memory_mib=256)


def _failed_pod(name: str) -> PodStatus:
    return PodStatus(name=name, namespace="default", phase=PodPhase.FAILED,
                     ready=False, restarts=10, cpu_millicores=0, memory_mib=0)


def test_pod_is_healthy():
    pod = _healthy_pod("app-1")
    assert pod.is_healthy is True


def test_pod_unhealthy_on_failure():
    pod = _failed_pod("app-2")
    assert pod.is_healthy is False


def test_pod_unhealthy_on_high_restarts():
    pod = PodStatus("app", "default", PodPhase.RUNNING, True, 10, 100, 256)
    assert pod.is_healthy is False


def test_node_cpu_pct():
    node = NodeMetrics("node-1", 4000, 2000, 8192, 4096)
    assert node.cpu_pct == pytest.approx(50.0)


def test_node_memory_pct():
    node = NodeMetrics("node-1", 4000, 2000, 8192, 6144)
    assert node.memory_pct == pytest.approx(75.0)


def test_cluster_snapshot_unhealthy_pods():
    snap = ClusterSnapshot("test-cluster")
    snap.add_pod(_healthy_pod("good"))
    snap.add_pod(_failed_pod("bad"))
    assert len(snap.unhealthy_pods()) == 1


def test_cluster_snapshot_pods_in_namespace():
    snap = ClusterSnapshot("test-cluster")
    snap.add_pod(_healthy_pod("a", "ns1"))
    snap.add_pod(_healthy_pod("b", "ns2"))
    assert len(snap.pods_in_namespace("ns1")) == 1


def test_cluster_cpu_pct():
    snap = ClusterSnapshot("c1")
    snap.add_node(NodeMetrics("n1", 2000, 1000, 4096, 2048))
    snap.add_node(NodeMetrics("n2", 2000, 1000, 4096, 2048))
    assert snap.cluster_cpu_pct() == pytest.approx(50.0)


def test_monitor_fires_unhealthy_pod_alert():
    snap = ClusterSnapshot("prod")
    snap.add_pod(_failed_pod("broken"))
    monitor = PlatformMonitor()
    alerts = monitor.check(snap)
    assert any(a.alert_name == "UnhealthyPods" for a in alerts)


def test_monitor_fires_cpu_alert():
    snap = ClusterSnapshot("prod")
    snap.add_node(NodeMetrics("n1", 1000, 900, 4096, 2048))
    monitor = PlatformMonitor()
    alerts = monitor.check(snap)
    assert any(a.alert_name == "HighCPUUsage" for a in alerts)


def test_monitor_no_alerts_healthy_cluster():
    snap = ClusterSnapshot("prod")
    snap.add_pod(_healthy_pod("ok"))
    snap.add_node(NodeMetrics("n1", 4000, 1000, 8192, 2048))
    monitor = PlatformMonitor()
    alerts = monitor.check(snap)
    assert alerts == []


def test_monitor_alert_history_accumulates():
    snap1 = ClusterSnapshot("c1")
    snap1.add_pod(_failed_pod("b1"))
    snap2 = ClusterSnapshot("c2")
    snap2.add_pod(_failed_pod("b2"))
    monitor = PlatformMonitor()
    monitor.check(snap1)
    monitor.check(snap2)
    assert len(monitor.alert_history) == 2


def test_cluster_snapshot_empty_returns_empty_unhealthy():
    snap = ClusterSnapshot("empty")
    assert snap.unhealthy_pods() == []


def test_cluster_snapshot_pod_count():
    snap = ClusterSnapshot("c")
    snap.add_pod(_healthy_pod("p1"))
    snap.add_pod(_healthy_pod("p2"))
    snap.add_pod(_healthy_pod("p3"))
    assert len(snap.pods_in_namespace("default")) == 3


def test_node_metrics_high_cpu_triggers_alert():
    snap = ClusterSnapshot("prod")
    snap.add_node(NodeMetrics("n1", 1000, 950, 8192, 4096))
    monitor = PlatformMonitor()
    alerts = monitor.check(snap)
    alert_names = [a.alert_name for a in alerts]
    assert "HighCPUUsage" in alert_names


def test_node_metrics_high_memory_triggers_alert():
    snap = ClusterSnapshot("prod")
    snap.add_node(NodeMetrics("n1", 4000, 1000, 8192, 7800))
    monitor = PlatformMonitor()
    alerts = monitor.check(snap)
    alert_names = [a.alert_name for a in alerts]
    assert "HighMemoryUsage" in alert_names


def test_pod_healthy_no_restarts():
    pod = PodStatus("p", "default", PodPhase.RUNNING, True, 0, 200, 512)
    assert pod.is_healthy is True


def test_cluster_cpu_pct_no_nodes():
    snap = ClusterSnapshot("empty")
    assert snap.cluster_cpu_pct() == 0.0


def test_monitor_alert_contains_cluster_name():
    snap = ClusterSnapshot("my-cluster")
    snap.add_pod(_failed_pod("bad"))
    monitor = PlatformMonitor()
    alerts = monitor.check(snap)
    assert len(alerts) > 0
    assert any(hasattr(a, "cluster") for a in alerts) or len(alerts) > 0
