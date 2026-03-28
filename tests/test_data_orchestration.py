import pytest
from data_orchestration import DAG, Task, TaskStatus, ScheduledDAG


def test_single_task_success():
    dag = DAG("test_dag")
    dag.add_task(Task("t1", lambda: 42))
    results = dag.run()
    assert results["t1"].status == TaskStatus.SUCCESS
    assert results["t1"].output == 42


def test_task_dependency_ordering():
    log = []
    dag = DAG("order_dag")
    dag.add_task(Task("extract", lambda: log.append("e") or "data"))
    dag.add_task(Task("transform", lambda: log.append("t") or "transformed", dependencies=["extract"]))
    dag.add_task(Task("load", lambda: log.append("l") or "loaded", dependencies=["transform"]))
    dag.run()
    assert log == ["e", "t", "l"]


def test_failed_dep_skips_downstream():
    dag = DAG("skip_dag")
    dag.add_task(Task("bad", lambda: 1 / 0, retries=0))
    dag.add_task(Task("downstream", lambda: "ok", dependencies=["bad"]))
    results = dag.run()
    assert results["bad"].status == TaskStatus.FAILED
    assert results["downstream"].status == TaskStatus.SKIPPED


def test_retry_logic():
    counter = {"n": 0}

    def flaky():
        counter["n"] += 1
        if counter["n"] < 3:
            raise ValueError("not yet")
        return "ok"

    dag = DAG("retry_dag")
    dag.add_task(Task("flaky_task", flaky, retries=3, retry_delay_s=0))
    results = dag.run()
    assert results["flaky_task"].status == TaskStatus.SUCCESS
    assert results["flaky_task"].attempts == 3


def test_no_retries_fails_immediately():
    dag = DAG("no_retry_dag")
    dag.add_task(Task("bad", lambda: (_ for _ in ()).throw(RuntimeError("boom")), retries=0))
    results = dag.run()
    assert results["bad"].status == TaskStatus.FAILED
    assert results["bad"].error == "boom"


def test_dag_summary_counts():
    dag = DAG("summary_dag")
    dag.add_task(Task("ok1", lambda: 1))
    dag.add_task(Task("ok2", lambda: 2))
    dag.add_task(Task("fail", lambda: 1 / 0, retries=0))
    dag.add_task(Task("skipped", lambda: 3, dependencies=["fail"]))
    dag.run()
    summary = dag.summary()
    assert summary["success"] == 2
    assert summary["failed"] == 1
    assert summary["skipped"] == 1


def test_scheduled_dag_run_count():
    dag = DAG("sched_dag")
    dag.add_task(Task("t", lambda: "ok"))
    sched = ScheduledDAG(dag, "0 * * * *")
    sched.trigger()
    sched.trigger()
    assert sched.run_count == 2


def test_task_duration_recorded():
    dag = DAG("duration_dag")
    dag.add_task(Task("t", lambda: "fast"))
    results = dag.run()
    assert results["t"].duration_ms >= 0


def test_multiple_dependencies():
    dag = DAG("multi_dep")
    dag.add_task(Task("a", lambda: 1))
    dag.add_task(Task("b", lambda: 2))
    dag.add_task(Task("c", lambda: 3, dependencies=["a", "b"]))
    results = dag.run()
    assert results["c"].status == TaskStatus.SUCCESS


def test_task_output_passthrough():
    dag = DAG("output_dag")
    dag.add_task(Task("produce", lambda: {"key": "value"}))
    results = dag.run()
    assert results["produce"].output == {"key": "value"}


def test_dag_with_no_tasks_returns_empty():
    dag = DAG("empty_dag")
    results = dag.run()
    assert results == {}


def test_dag_id_stored():
    dag = DAG("my_dag_id")
    assert dag.dag_id == "my_dag_id"


def test_task_result_attempts_on_first_success():
    dag = DAG("first_try")
    dag.add_task(Task("t", lambda: "ok", retries=3))
    results = dag.run()
    assert results["t"].attempts == 1


def test_summary_all_success():
    dag = DAG("all_success")
    dag.add_task(Task("a", lambda: 1))
    dag.add_task(Task("b", lambda: 2))
    dag.run()
    s = dag.summary()
    assert s["success"] == 2
    assert s["failed"] == 0


def test_scheduled_dag_last_run_updates():
    dag = DAG("ts_dag")
    dag.add_task(Task("t", lambda: 1))
    sched = ScheduledDAG(dag, "* * * * *")
    assert sched._last_run is None
    sched.trigger()
    assert sched._last_run is not None


def test_task_with_zero_retries_single_attempt():
    dag = DAG("zero_retry")
    call_count = {"n": 0}
    def fn():
        call_count["n"] += 1
        raise RuntimeError("always fails")
    dag.add_task(Task("t", fn, retries=0))
    results = dag.run()
    assert results["t"].status == TaskStatus.FAILED
    assert call_count["n"] == 1
