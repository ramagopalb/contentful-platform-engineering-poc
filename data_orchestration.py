"""
Data Orchestration Module — Contentful Data Platform POC
Airflow-style DAG orchestration, task scheduling, dependency management, retry logic.
"""
from __future__ import annotations
import time
import logging
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Any
from enum import Enum

logger = logging.getLogger(__name__)


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    RETRYING = "retrying"


@dataclass
class TaskResult:
    task_id: str
    status: TaskStatus
    output: Any = None
    error: Optional[str] = None
    duration_ms: float = 0.0
    attempts: int = 1


@dataclass
class Task:
    task_id: str
    fn: Callable
    retries: int = 3
    retry_delay_s: float = 0.01
    dependencies: List[str] = field(default_factory=list)
    timeout_s: Optional[float] = None


class DAG:
    """Directed Acyclic Graph of tasks for data pipeline orchestration."""

    def __init__(self, dag_id: str, description: str = ""):
        self.dag_id = dag_id
        self.description = description
        self._tasks: Dict[str, Task] = {}
        self._results: Dict[str, TaskResult] = {}

    def add_task(self, task: Task) -> "DAG":
        self._tasks[task.task_id] = task
        return self

    def _topological_sort(self) -> List[str]:
        visited: set = set()
        order: List[str] = []

        def dfs(tid: str):
            if tid in visited:
                return
            visited.add(tid)
            for dep in self._tasks[tid].dependencies:
                if dep in self._tasks:
                    dfs(dep)
            order.append(tid)

        for tid in self._tasks:
            dfs(tid)
        return order

    def _deps_satisfied(self, task: Task) -> bool:
        for dep in task.dependencies:
            result = self._results.get(dep)
            if result is None or result.status != TaskStatus.SUCCESS:
                return False
        return True

    def run(self) -> Dict[str, TaskResult]:
        order = self._topological_sort()
        for tid in order:
            task = self._tasks[tid]
            if not self._deps_satisfied(task):
                self._results[tid] = TaskResult(
                    task_id=tid, status=TaskStatus.SKIPPED
                )
                continue
            self._results[tid] = self._execute_task(task)
        return self._results

    def _execute_task(self, task: Task) -> TaskResult:
        for attempt in range(1, task.retries + 2):
            start = time.monotonic()
            try:
                output = task.fn()
                duration = (time.monotonic() - start) * 1000
                return TaskResult(
                    task_id=task.task_id,
                    status=TaskStatus.SUCCESS,
                    output=output,
                    duration_ms=duration,
                    attempts=attempt,
                )
            except Exception as exc:
                duration = (time.monotonic() - start) * 1000
                if attempt <= task.retries:
                    time.sleep(task.retry_delay_s)
                    continue
                return TaskResult(
                    task_id=task.task_id,
                    status=TaskStatus.FAILED,
                    error=str(exc),
                    duration_ms=duration,
                    attempts=attempt,
                )
        return TaskResult(task_id=task.task_id, status=TaskStatus.FAILED)

    @property
    def results(self) -> Dict[str, TaskResult]:
        return self._results

    def summary(self) -> Dict[str, int]:
        counts: Dict[str, int] = {s.value: 0 for s in TaskStatus}
        for r in self._results.values():
            counts[r.status.value] += 1
        return counts


class ScheduledDAG:
    """Cron-style scheduler wrapper for a DAG."""

    def __init__(self, dag: DAG, schedule_cron: str):
        self.dag = dag
        self.schedule_cron = schedule_cron
        self._run_count = 0
        self._last_run: Optional[float] = None

    def trigger(self) -> Dict[str, TaskResult]:
        self._run_count += 1
        self._last_run = time.time()
        return self.dag.run()

    @property
    def run_count(self) -> int:
        return self._run_count
