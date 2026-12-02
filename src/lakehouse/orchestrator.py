"""Lightweight topological DAG orchestrator with retry policy and run telemetry."""

import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Set


@dataclass
class TaskResult:
    task_id: str
    status: str
    attempts: int
    duration_sec: float
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class DAGTask:
    task_id: str
    fn: Callable[[Dict[str, Any]], Dict[str, Any]]
    depends_on: List[str] = field(default_factory=list)
    retries: int = 2
    retry_delay_sec: float = 0.5


class DAGOrchestrator:
    """Executes pipeline tasks in topological dependency order with retries and lineage tracking."""

    def __init__(self, name: str) -> None:
        self.name = name
        self._tasks: Dict[str, DAGTask] = {}

    def add_task(self, task: DAGTask) -> None:
        self._tasks[task.task_id] = task

    def topological_order(self) -> List[DAGTask]:
        visited: Set[str] = set()
        visiting: Set[str] = set()
        order: List[DAGTask] = []

        def dfs(tid: str) -> None:
            if tid in visiting:
                raise ValueError(f"Cycle detected in DAG involving task '{tid}'")
            if tid in visited:
                return
            visiting.add(tid)
            for dep in self._tasks[tid].depends_on:
                if dep not in self._tasks:
                    raise KeyError(f"Task '{tid}' depends on unknown task '{dep}'")
                dfs(dep)
            visiting.remove(tid)
            visited.add(tid)
            order.append(self._tasks[tid])

        for tid in self._tasks:
            dfs(tid)
        return order

    def run(self, context: Dict[str, Any] | None = None) -> Dict[str, Any]:
        ctx = context if context is not None else {}
        t_start = time.perf_counter()
        results: List[TaskResult] = []

        for task in self.topological_order():
            t0 = time.perf_counter()
            last_exc: Exception | None = None
            attempts = 0
            for attempt in range(1, task.retries + 2):
                attempts = attempt
                try:
                    meta = task.fn(ctx) or {}
                    results.append(
                        TaskResult(
                            task_id=task.task_id,
                            status="SUCCESS",
                            attempts=attempts,
                            duration_sec=round(time.perf_counter() - t0, 3),
                            metadata=meta,
                        )
                    )
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    if attempt <= task.retries:
                        time.sleep(task.retry_delay_sec * attempt)
            if last_exc is not None:
                raise RuntimeError(f"DAG task '{task.task_id}' failed after {attempts} attempts") from last_exc

        return {
            "dag": self.name,
            "status": "SUCCESS",
            "total_duration_sec": round(time.perf_counter() - t_start, 3),
            "tasks": [
                {
                    "task_id": r.task_id,
                    "status": r.status,
                    "attempts": r.attempts,
                    "duration_sec": r.duration_sec,
                    "metadata": r.metadata,
                }
                for r in results
            ],
        }
