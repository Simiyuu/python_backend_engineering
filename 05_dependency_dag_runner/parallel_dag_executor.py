from collections.abc import Callable, Iterable 
from dataclasses import dataclass, field 
from enum import Enum 
import time 
from typing import Any 

class DagExecutionError(Exception):
    pass

class CyclicDependencyError(DagExecutionError):
    pass 

class UnknownDependencyError(DagExecutionError):
    pass 

class NodeStatus(str, Enum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"

@dataclass(frozen=True, slots=True)
class TaskNode:
    task_id: str 
    dependencies: tuple[str, ...]
    handler: Callable[[dict[str, Any]], Any]

@dataclass(frozen=True, slots=True)
class NodeOutcome:
    task_id: str 
    status: NodeStatus 
    result: Any = None 
    error: str | None = None 

@dataclass
class DagRunReport:
    execution_waves: list[list[str]] = field(default_factory=list)
    outcomes: dict[str, NodeOutcome] = field(default_factory=dict)
    succeeded_count: int = 0 
    failed_count: int = 0 
    skipped_count: int = 0

class DependencyDagRunner:
    def __init__(self) -> None:
        self._nodes: dict[str, TaskNode] = {}

    def register_task(
        self, 
        task_id: str,
        dependencies: Iterable[str],
        handler: Callable[[dict[str, Any]], Any],
    ) -> None:
        if task_id in self._nodes:
            raise DagExecutionError(f"Duplicate task_id: {task_id}")
        unique_deps = tuple(dict.fromkeys(dependencies))
        self._nodes[task_id] = TaskNode (
            task_id=task_id,
            dependencies=unique_deps,
            handler=handler,
        )

    def compute_execution_waves(self) -> list[list[str]]:
        for task_id, node in self._nodes.items():
            for dep in node.dependencies:
                if dep not in self._nodes:
                    raise UnknownDependencyError(
                        f"Task '{task_id}' depends on unknown task '{dep}'"
                    )
        in_degree: dict[str, int] = {
            task_id: len(node.dependencies) for task_id, node in self._nodes.items()
        }
        dependents: dict[str, list[str]] = {task_id: [] for task_id in self._nodes}

        for task_id, node in self._nodes.items():
            for dep in node.dependencies:
                dependents[dep].append(task_id)

        current_wave = sorted(tid for tid, deg in in_degree.items() if deg == 0)
        waves: list[list[str]] = []
        scheduled_count = 0

        while current_wave:
            waves.append(current_wave)
            scheduled_count += len(current_wave)
            next_candidates: list[str] = []

            for task_id in current_wave:
                for child_id in dependents[task_id]:
                    in_degree[child_id] -= 1
                    if in_degree[child_id] == 0:
                        next_candidates.append(child_id)

            current_wave = sorted(next_candidates)

        if scheduled_count != len(self._nodes):
            blocked = sorted(tid for tid, deg in in_degree.items() if deg > 0)
            raise CyclicDependencyError(f"Cycle detected involving tasks: {blocked}")

        return waves 

    def execute(self) -> DagRunReport:
        waves = self.compute_execution_waves()
        report = DagRunReport(execution_waves=waves)
        context: dict[str, Any] = {}
        blocked_upstream: set[str] = set()

        for wave in waves:
            for task_id in wave:
                node = self._nodes[task_id]
                failed_deps = [dep for dep in node.dependencies if dep in blocked_upstream]
                if failed_deps:
                    report.outcomes[task_id] = NodeOutcome(
                        task_id=task_id,
                        status=NodeStatus.SKIPPED,
                        error=f"Upstream dependency failed: {failed_deps[0]}",
                    )
                    report.skipped_count += 1
                    blocked_upstream.add(task_id)
                    continue
                try:
                    output = node.handler(context)
                except Exception as exc:
                    report.outcomes[task_id] = NodeOutcome(
                        task_id=task_id,
                        status=NodeStatus.FAILED,
                        error=f"{type(exc).__name__}: {exc}",
                    )
                    report.failed_count += 1
                    blocked_upstream.add(task_id)
                else: 
                    context[task_id] = output
                    report.outcomes[task_id] = NodeOutcome(
                        task_id=task_id,
                        status=NodeStatus.SUCCEEDED,
                        result=output,
                    )
                    report.succeeded_count += 1

        return report

if __name__ == "__main__":
    dag = DependencyDagRunner()
    dag.register_task("fetch_fx_rates", [], lambda _: {"KES_USD": 129.50})
    dag.register_task("load_ledger", [], lambda _: [1000, 2500, 500])
    dag.register_task(
        "compute_fees",
        ["fetch_fx_rates", "load_ledger"],
        lambda ctx: sum(ctx["load_ledger"]) * 0.015,
    )
    dag.register_task(
        "audit_kyc",
        ["load_ledger"],
        lambda ctx: len(ctx["load_ledger"]) == 3,
    )
    dag.register_task(
        "post_settlement",
        ["compute_fees", "audit_kyc"],
        lambda ctx: {
            "total": sum(ctx["load_ledger"]),
            "fees": ctx["compute_fees"],
            "kyc_ok": ctx["audit_kyc"],
        },
    )

    report = dag.execute()
    assert report.execution_waves == [
        ["fetch_fx_rates", "load_ledger"],
        ["audit_kyc", "compute_fees"],
        ["post_settlement"],
    ]
    assert report.succeeded_count == 5
    assert report.failed_count == 0 
    assert report.skipped_count == 0 
    assert report.outcomes["post_settlement"].result == {
        "total": 4000,
        "fees": 60.0,
        "kyc_ok": True,
    }

    failing_dag = DependencyDagRunner()
    failing_dag.register_task("fetch_fx_rates", [], lambda _: 128.50)
    failing_dag.register_task(
        "load_ledger",
        [],
        lambda _: (_ for _ in ()).throw(RuntimeError("DB timeout")),
    )
    failing_dag.register_task("compute_fees", ["load_ledger"], lambda _: 0.0)
    failing_dag.register_task("post_settlement", ["compute_fees", "fetch_fx_rates"], lambda _: True)

    fail_report = failing_dag.execute()
    assert fail_report.succeeded_count == 1
    assert fail_report.failed_count == 1
    assert fail_report.skipped_count == 2
    assert fail_report.outcomes["fetch_fx_rates"].status == NodeStatus.SUCCEEDED
    assert fail_report.outcomes["load_ledger"].status == NodeStatus.FAILED
    assert fail_report.outcomes["compute_fees"].status == NodeStatus.SKIPPED
    assert fail_report.outcomes["post_settlement"].status == NodeStatus.SKIPPED

    cyclic_dag = DependencyDagRunner()
    cyclic_dag.register_task("A", ["C"], lambda _: 1)
    cyclic_dag.register_task("B", ["A"], lambda _: 2)
    cyclic_dag.register_task("C", ["B"], lambda _: 3)
    try:
        cyclic_dag.compute_execution_waves()
        raise AssertionError("Expected CyclicDependencyError")
    except CyclicDependencyError:
        pass

    missing_dep_dag = DependencyDagRunner()
    missing_dep_dag.register_task("A", ["NON_EXISTENT"], lambda _: 1)
    try:
        missing_dep_dag.compute_execution_waves()
        raise AssertionError("Expected UnknownDependencyError")
    except UnknownDependencyError:
        pass 
    
    bench_dag = DependencyDagRunner()
    for wave_idx in range(100):
        for slot in range(100):
            tid = f"T_{wave_idx:03d}_{slot:03d}"
            deps = [f"T_{wave_idx - 1:03d}_{slot:03d}"] if wave_idx > 0 else []
            bench_dag.register_task(tid, deps, lambda _: 1)

    start = time.perf_counter()
    bench_report = bench_dag.execute()
    elapsed = time.perf_counter() - start
    assert len(bench_report.execution_waves) == 100
    assert bench_report.succeeded_count == 10_000
    assert elapsed < 1.5, f"DAG excecution too slow: {elapsed:.4f}s"

    print(f"All assertions passed! (10k DAG runtime: {elapsed * 1000:.2f} ms)")