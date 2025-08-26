from __future__ import annotations

import asyncio
import logging
import time
from typing import Optional, TypeAlias, Union

from .models import Step, StepStarted, StepResult
from .registry import DefaultHandlerRegistry

SENTINEL = object()
logger = logging.getLogger("workflow.executor")

TaskItem: TypeAlias = Union["Step", object]
ResultItem: TypeAlias = Union["StepStarted", "StepResult"]


class InProcessExecutor:
    def __init__(self, num_workers: int = 4, timeout_seconds: float | None = None) -> None:
        self.num_workers = num_workers
        self.timeout_seconds = timeout_seconds
        self._workers = []

    async def run(self, *, task_queue: asyncio.Queue[TaskItem], result_queue: asyncio.Queue[ResultItem],
                  registry: DefaultHandlerRegistry, num_workers: Optional[int] = None) -> None:
        n = num_workers or self.num_workers

        async def worker(idx: int) -> None:
            while True:
                item = await task_queue.get()
                if item is SENTINEL:
                    logger.debug("worker %s shutting down", idx)
                    task_queue.task_done()
                    break
                step: Step = item
                logger.debug("worker %s picked step %s", idx, step.id)
                await result_queue.put(StepStarted(step.id, time.time()))
                started = time.time()
                try:
                    handler = registry.get(step.type)
                    if self.timeout_seconds is not None:
                        await asyncio.wait_for(handler(step), timeout=self.timeout_seconds)
                    else:
                        await handler(step)
                    ended = time.time()
                    await result_queue.put(
                        StepResult(step.id, ok=True, started_at=started, ended_at=ended,
                                   duration_ms=int((ended - started) * 1000))
                    )
                except asyncio.TimeoutError:
                    ended = time.time()
                    await result_queue.put(
                        StepResult(step.id, ok=False,
                                   error=f"timeout after {self.timeout_seconds}s",
                                   started_at=started, ended_at=ended,
                                   duration_ms=int((ended - started) * 1000))
                    )
                except Exception as e:
                    ended = time.time()
                    await result_queue.put(
                        StepResult(step.id, ok=False, error=str(e),
                                   started_at=started, ended_at=ended,
                                   duration_ms=int((ended - started) * 1000))
                    )
                finally:
                    task_queue.task_done()

        self._workers = [asyncio.create_task(worker(i)) for i in range(n)]
        await asyncio.gather(*self._workers)
