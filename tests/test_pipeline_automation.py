import pytest
from pipeline_automation import (
    ExtractStep, TransformStep, LoadStep, ETLPipeline,
    PipelineMetrics, PipelineMonitor, AlertRule, build_default_monitor
)


def test_extract_respects_batch_size():
    step = ExtractStep("source", batch_size=5)
    result = step.extract(range(20))
    assert len(result) == 5


def test_transform_applies_functions():
    step = TransformStep([lambda x: x * 2, lambda x: x + 1])
    out, dropped = step.transform([1, 2, 3])
    assert out == [3, 5, 7]
    assert dropped == 0


def test_transform_drops_on_error():
    def bad(x):
        if x == 2:
            raise ValueError("bad")
        return x

    step = TransformStep([bad])
    out, dropped = step.transform([1, 2, 3])
    assert out == [1, 3]
    assert dropped == 1


def test_load_stores_records():
    step = LoadStep("sink")
    count = step.load([10, 20, 30])
    assert count == 3
    assert step.stored == [10, 20, 30]


def test_etl_pipeline_full_run():
    pipeline = ETLPipeline(
        "test",
        ExtractStep("src", 10),
        TransformStep([lambda x: x + 1]),
        LoadStep("sink"),
    )
    metrics = pipeline.run(range(100))
    assert metrics.records_in == 10
    assert metrics.records_out == 10
    assert metrics.records_dropped == 0


def test_etl_pipeline_metrics_success_rate():
    pipeline = ETLPipeline(
        "rate_test",
        ExtractStep("src", 10),
        TransformStep([lambda x: x]),
        LoadStep("sink"),
    )
    metrics = pipeline.run(range(10))
    assert metrics.success_rate == 1.0


def test_pipeline_monitor_fires_low_success_rate():
    monitor = build_default_monitor()
    metrics = PipelineMetrics(records_in=100, records_out=80, records_dropped=20)
    alerts = monitor.evaluate("my_pipeline", metrics)
    names = [a["rule"] for a in alerts]
    assert "low_success_rate" in names


def test_pipeline_monitor_fires_high_drop_rate():
    monitor = build_default_monitor()
    metrics = PipelineMetrics(records_in=100, records_out=85, records_dropped=15)
    alerts = monitor.evaluate("dp", metrics)
    names = [a["rule"] for a in alerts]
    assert "high_drop_rate" in names


def test_pipeline_monitor_no_alerts_healthy():
    monitor = build_default_monitor()
    metrics = PipelineMetrics(records_in=100, records_out=100, records_dropped=0, duration_ms=1000)
    alerts = monitor.evaluate("healthy_pipeline", metrics)
    assert alerts == []


def test_pipeline_throughput_calculation():
    m = PipelineMetrics(records_out=1000, duration_ms=2000)
    assert m.throughput == pytest.approx(500.0)


def test_pipeline_metrics_zero_duration_throughput():
    m = PipelineMetrics(records_out=100, duration_ms=0)
    assert m.throughput == 0.0


def test_pipeline_metrics_zero_records_in_success_rate():
    m = PipelineMetrics(records_in=0, records_out=0)
    assert m.success_rate == 1.0


def test_extract_with_fewer_records_than_batch():
    step = ExtractStep("src", batch_size=100)
    result = step.extract([1, 2, 3])
    assert result == [1, 2, 3]


def test_transform_empty_input():
    step = TransformStep([lambda x: x * 2])
    out, dropped = step.transform([])
    assert out == []
    assert dropped == 0


def test_load_step_accumulates_across_calls():
    step = LoadStep("sink")
    step.load([1, 2])
    step.load([3, 4])
    assert step.stored == [1, 2, 3, 4]


def test_etl_pipeline_drops_counted():
    pipeline = ETLPipeline(
        "drop_test",
        ExtractStep("src", 5),
        TransformStep([lambda x: 1 / x]),
        LoadStep("sink"),
    )
    metrics = pipeline.run([0, 1, 2, 3, 4])
    assert metrics.records_dropped == 1


def test_pipeline_monitor_slow_alert():
    monitor = build_default_monitor()
    metrics = PipelineMetrics(records_in=100, records_out=100, records_dropped=0, duration_ms=40000)
    alerts = monitor.evaluate("slow_pipe", metrics)
    names = [a["rule"] for a in alerts]
    assert "slow_pipeline" in names


def test_pipeline_monitor_accumulates_alert_history():
    monitor = build_default_monitor()
    m = PipelineMetrics(records_in=100, records_out=80, records_dropped=20)
    monitor.evaluate("p1", m)
    monitor.evaluate("p2", m)
    assert len(monitor.all_alerts) == 4
