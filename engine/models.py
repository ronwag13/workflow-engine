from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, Optional, Set, NewType, List, Tuple

StepId = NewType("StepId", str)


class StepType(str, Enum):
    SEND_EMAIL = "send_email"
    UPDATE_GRANT_STATUS = "update_grant_status"


class Status(str, Enum):
    PENDING = "pending"
    READY = "ready"
    QUEUED = "queued"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


class TriggerRule(str, Enum):
    ALL_DONE = "all_done"
    ALL_SUCCESS = "all_success"
    ANY_SUCCESS = "any_success"
    NONE_FAILED = "none_failed"


@dataclass(frozen=True)
class Step:
    id: StepId
    type: StepType
    params: Dict[str, Any] = field(default_factory=dict)
    deps: Set[StepId] = field(default_factory=set)
    trigger_rule: TriggerRule = TriggerRule.ALL_DONE


@dataclass
class StepStarted:
    step_id: StepId
    started_at: float


@dataclass
class StepResult:
    step_id: StepId
    ok: bool
    error: Optional[str] = None
    started_at: Optional[float] = None
    ended_at: Optional[float] = None
    duration_ms: Optional[int] = None


@dataclass
class WorkflowSpec:
    steps: Dict[StepId, Step] = field(default_factory=dict)
    adjacency: Dict[StepId, Set[StepId]] = field(default_factory=dict)  # downstreams
    reverse_adjacency: Dict[StepId, Set[StepId]] = field(default_factory=dict)  # upstreams

    def add_step(self, step: Step) -> None:
        if step.id in self.steps:
            raise DuplicateStepIdError(f"duplicate step id: {step.id}")
        self.steps[step.id] = step
        self.adjacency.setdefault(step.id, set())
        self.reverse_adjacency.setdefault(step.id, set())
        for dep in step.deps:
            self.adjacency.setdefault(dep, set()).add(step.id)
            self.reverse_adjacency.setdefault(step.id, set()).add(dep)

    def validate(self) -> None:
        for s in self.steps.values():
            for dep in s.deps:
                if dep not in self.steps:
                    raise UnknownStepError(f"unknown dependency: {dep} for step {s.id}")
        indeg = {sid: len(self.reverse_adjacency.get(sid, set())) for sid in self.steps}
        queue = [sid for sid, d in indeg.items() if d == 0]
        visited = 0
        while queue:
            u = queue.pop()
            visited += 1
            for v in self.adjacency.get(u, set()):
                indeg[v] -= 1
                if indeg[v] == 0:
                    queue.append(v)
        if visited != len(self.steps):
            raise CyclicDependencyError("workflow contains a cycle")


@dataclass
class RunState:
    status_by_step: Dict[StepId, Status] = field(default_factory=dict)
    result_by_step: Dict[StepId, Optional[StepResult]] = field(default_factory=dict)
    deps_total: Dict[StepId, int] = field(default_factory=dict)
    deps_done: Dict[StepId, int] = field(default_factory=dict)
    deps_success: Dict[StepId, int] = field(default_factory=dict)
    deps_failed: Dict[StepId, int] = field(default_factory=dict)
    ready: Set[StepId] = field(default_factory=set)
    queued: Set[StepId] = field(default_factory=set)
    running: Set[StepId] = field(default_factory=set)


@dataclass
class RunSummary:
    statuses: Dict[StepId, Status]
    failures: List[Tuple[StepId, str]] = field(default_factory=list)
    skipped: List[Tuple[StepId, str]] = field(default_factory=list)
    total_duration_ms: Optional[int] = None


class WorkflowError(Exception): ...


class DuplicateStepIdError(WorkflowError): ...


class UnknownStepError(WorkflowError): ...


class CyclicDependencyError(WorkflowError): ...


class UnknownStepTypeError(WorkflowError): ...
