from __future__ import annotations
import asyncio
import time
from typing import Dict, Callable, Awaitable
from .models import Step, StepType, UnknownStepTypeError

StepHandler = Callable[[Step], Awaitable[None]]


class DefaultHandlerRegistry:
    def __init__(self) -> None:
        self._handlers: Dict[StepType, StepHandler] = {
            StepType.SEND_EMAIL: self._send_email,
            StepType.UPDATE_GRANT_STATUS: self._update_grant_status,
        }

    def get(self, step_type: StepType) -> StepHandler:
        try:
            return self._handlers[step_type]
        except KeyError:
            raise UnknownStepTypeError(f"no handler for step type {step_type}")

    async def _send_email(self, step: Step) -> None:
        to = step.params.get("to", "unknown@nowhere")
        subject = step.params.get("subject", "(no subject)")
        delay = float(step.params.get("sleep", 0.1))
        print(f"[handler] send_email: to={to} subject={subject}")
        if step.params.get("fail"):
            raise RuntimeError(step.params.get("error", "forced failure (send_email)"))
        await asyncio.sleep(delay)

    async def _update_grant_status(self, step: Step) -> None:
        gid = step.params.get("grant_id", "NA")
        new_status = step.params.get("new_status", "NA")
        delay = float(step.params.get("sleep", 0.1))
        print(f"[handler] update_grant_status: grant_id={gid} new_status={new_status}")
        if step.params.get("fail"):
            raise RuntimeError(step.params.get("error", "forced failure (update_grant_status)"))
        await asyncio.sleep(delay)
