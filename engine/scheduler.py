from __future__ import annotations
import asyncio
import logging
from typing import Optional, Union
from .models import WorkflowSpec, RunState, RunSummary, Status, TriggerRule, StepResult, StepStarted, StepId
from .executor import InProcessExecutor, SENTINEL
from .registry import DefaultHandlerRegistry

logger = logging.getLogger("workflow.scheduler")

ResultItem = Union[StepStarted, StepResult]


class DefaultScheduler:
    def __init__(self, spec: WorkflowSpec, *, max_concurrency: int = 4) -> None:
        self.spec = spec
        self.max_concurrency = max_concurrency

    async def run(self, *, executor: InProcessExecutor, registry: DefaultHandlerRegistry,
                  task_queue: Optional[asyncio.Queue["Step"]] = None,
                  result_queue: Optional[asyncio.Queue[ResultItem]] = None) -> RunSummary:
        tq = task_queue or asyncio.Queue()
        rq = result_queue or asyncio.Queue()
        state = self._init_state()
        exec_task = asyncio.create_task(executor.run(task_queue=tq, result_queue=rq, registry=registry))
        try:
            while True:
                self._dispatch_ready(state, tq)
                if not state.ready and not state.queued and not state.running:
                    for sid, st in list(state.status_by_step.items()):
                        if st == Status.PENDING:
                            state.status_by_step[sid] = Status.SKIPPED
                    break
                event = await rq.get()
                if isinstance(event, StepStarted):
                    self._on_started(state, event)
                elif isinstance(event, StepResult):
                    self._on_result(state, event)
                rq.task_done()
        finally:
            for _ in range(executor.num_workers):
                await tq.put(SENTINEL)
            await tq.join()
            await asyncio.gather(exec_task, return_exceptions=True)
        failures = []
        skipped = []
        for sid, st in state.status_by_step.items():
            if st == Status.FAILED:
                err = None
                res = state.result_by_step.get(sid)
                if res is not None:
                    err = res.error
                failures.append((sid, err or "unknown"))
            elif st == Status.SKIPPED:
                skipped.append((sid, "unmet_dependencies"))

        return RunSummary(
            statuses=dict(state.status_by_step),
            failures=failures,
            skipped=skipped,
        )

    def _init_state(self) -> RunState:
        state = RunState()
        for sid, step in self.spec.steps.items():
            deps = self.spec.reverse_adjacency.get(sid, set())
            state.deps_total[sid] = len(deps)
            state.deps_done[sid] = 0
            state.deps_success[sid] = 0
            state.deps_failed[sid] = 0
            state.status_by_step[sid] = Status.PENDING
            state.result_by_step[sid] = None
        for sid, total in state.deps_total.items():
            if total == 0:
                state.status_by_step[sid] = Status.READY
                state.ready.add(sid)
        return state

    def _dispatch_ready(self, state: RunState, task_queue: asyncio.Queue) -> None:
        capacity = self.max_concurrency - (len(state.running) + len(state.queued))
        if capacity <= 0:
            return
        for sid in list(state.ready):
            if capacity <= 0:
                break
            state.ready.remove(sid)
            state.status_by_step[sid] = Status.QUEUED
            state.queued.add(sid)

            step = self.spec.steps[sid]
            logger.info("QUEUED | id=%s type=%s deps_total=%s trigger=%s",
                        sid, step.type.value, state.deps_total[sid], step.trigger_rule.value)

            task_queue.put_nowait(self.spec.steps[sid])
            capacity -= 1

    def _on_started(self, state: RunState, ev: StepStarted) -> None:
        sid = ev.step_id
        if state.status_by_step.get(sid) == Status.QUEUED:
            state.status_by_step[sid] = Status.RUNNING
            state.queued.discard(sid)
            state.running.add(sid)

            step = self.spec.steps[sid]
            logger.info("RUNNING | id=%s type=%s", sid, step.type.value)

    def _on_result(self, state: RunState, res: StepResult) -> None:
        sid = res.step_id
        state.status_by_step[sid] = Status.SUCCESS if res.ok else Status.FAILED
        state.running.discard(sid)
        state.result_by_step[sid] = res

        step = self.spec.steps[sid]
        if res.ok:
            logger.info("SUCCESS | id=%s type=%s duration_ms=%s",
                        sid, step.type.value, res.duration_ms)
        else:
            logger.error("FAILED  | id=%s type=%s duration_ms=%s error=%s",
                         sid, step.type.value, res.duration_ms, res.error)

        for child in self.spec.adjacency.get(sid, set()):
            self._update_child_readiness(state, child)

    def _update_child_readiness(self, state: RunState, child: StepId) -> None:
        ups = self.spec.reverse_adjacency.get(child, set())
        done = succ = fail = 0
        for u in ups:
            st = state.status_by_step[u]
            if st in (Status.SUCCESS, Status.FAILED, Status.SKIPPED):
                done += 1
                if st == Status.SUCCESS:
                    succ += 1
                elif st == Status.FAILED:
                    fail += 1
        state.deps_done[child] = done
        state.deps_success[child] = succ
        state.deps_failed[child] = fail

        if state.status_by_step[child] not in (Status.PENDING, Status.READY):
            return
        total = state.deps_total[child]
        trig = self.spec.steps[child].trigger_rule
        if trig == TriggerRule.ALL_DONE:
            if done == total:
                state.status_by_step[child] = Status.READY
                state.ready.add(child)
        elif trig == TriggerRule.ALL_SUCCESS:
            if succ == total:
                state.status_by_step[child] = Status.READY
                state.ready.add(child)
            elif done == total and succ != total:
                state.status_by_step[child] = Status.SKIPPED
        elif trig == TriggerRule.ANY_SUCCESS:
            if done == total and succ >= 1:
                state.status_by_step[child] = Status.READY
                state.ready.add(child)
            elif done == total and succ == 0:
                state.status_by_step[child] = Status.SKIPPED
        elif trig == TriggerRule.NONE_FAILED:
            if done == total and fail == 0:
                state.status_by_step[child] = Status.READY
                state.ready.add(child)
            elif done == total and fail > 0:
                state.status_by_step[child] = Status.SKIPPED
