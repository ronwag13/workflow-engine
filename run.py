import asyncio
import logging
import sys
from uuid import uuid4

from engine.executor import InProcessExecutor
from engine.models import *
from engine.registry import DefaultHandlerRegistry
from engine.scheduler import DefaultScheduler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)


def sid(p: str) -> StepId:
    return StepId(f"{p}_{uuid4().hex[:8]}")


async def example1():
    spec = WorkflowSpec()
    u1 = Step(sid("update"), StepType.UPDATE_GRANT_STATUS, params={"grant_id": 101, "new_status": "approved"})
    u2 = Step(sid("update"), StepType.UPDATE_GRANT_STATUS, params={"grant_id": 102, "new_status": "approved"})
    u3 = Step(sid("update"), StepType.UPDATE_GRANT_STATUS, params={"grant_id": 103, "new_status": "approved"})
    email = Step(sid("email"), StepType.SEND_EMAIL, params={"to": "ops@example.com", "subject": "All grants updated"},
                 deps={u1.id, u2.id, u3.id}, trigger_rule=TriggerRule.ALL_SUCCESS)
    for s in (u1, u2, u3, email): spec.add_step(s)
    spec.validate()
    scheduler = DefaultScheduler(spec, max_concurrency=4)
    summary = await scheduler.run(executor=InProcessExecutor(4), registry=DefaultHandlerRegistry())
    print("\n=== SUMMARY example1 ===")
    for k, v in summary.statuses.items(): print(k, v)
    if summary.failures:
        print("\nFailures:")
        for sid_, err in summary.failures:
            print(f"- {sid_}: {err}")


async def example2():
    spec = WorkflowSpec()
    e1 = Step(sid("email"), StepType.SEND_EMAIL, params={"to": "a@example.com", "subject": "Hello A"})
    e2 = Step(sid("email"), StepType.SEND_EMAIL, params={"to": "b@example.com", "subject": "Hello B"})
    upd = Step(sid("update"), StepType.UPDATE_GRANT_STATUS, params={"grant_id": 42, "new_status": "notified"},
               deps={e1.id, e2.id})
    for s in (e1, e2, upd): spec.add_step(s)
    spec.validate()
    scheduler = DefaultScheduler(spec, max_concurrency=4)
    summary = await scheduler.run(executor=InProcessExecutor(4, timeout_seconds=10),
                                  registry=DefaultHandlerRegistry())
    print("\n=== SUMMARY example2 ===")
    for k, v in summary.statuses.items(): print(k, v)
    if summary.failures:
        print("\nFailures:")
        for sid_, err in summary.failures:
            print(f"- {sid_}: {err}")


async def example3() -> None:
    """
    ALL_DONE (ברירת מחדל): אחד ה-upstreams נכשל → ה-downstream עדיין רץ.
    צפי: a1=FAILED, a2=SUCCESS, c=SUCCESS
    """
    spec = WorkflowSpec()
    a1 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "x@example.com", "subject": "A1", "fail": True, "error": "boom"})
    a2 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "y@example.com", "subject": "A2"})
    c = Step(sid("update"), StepType.UPDATE_GRANT_STATUS,
             deps={a1.id, a2.id},
             params={"grant_id": 501, "new_status": "notified"})  # ALL_DONE default

    for s in (a1, a2, c): spec.add_step(s)
    spec.validate()
    scheduler = DefaultScheduler(spec, max_concurrency=4)
    summary = await scheduler.run(executor=InProcessExecutor(4), registry=DefaultHandlerRegistry())

    print("\n=== SUMMARY example3 (ALL_DONE with one fail) ===")
    for k, v in summary.statuses.items(): print(k, v)
    if summary.failures:
        print("\nFailures:");
        [print(f"- {sid_}: {err}") for sid_, err in summary.failures]


async def example3() -> None:
    """
    ALL_DONE (ברירת מחדל): אחד ה-upstreams נכשל → ה-downstream עדיין רץ.
    צפי: a1=FAILED, a2=SUCCESS, c=SUCCESS
    """
    spec = WorkflowSpec()
    a1 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "x@example.com", "subject": "A1", "fail": True, "error": "boom"})
    a2 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "y@example.com", "subject": "A2"})
    c = Step(sid("update"), StepType.UPDATE_GRANT_STATUS,
             deps={a1.id, a2.id},
             params={"grant_id": 501, "new_status": "notified"})  # ALL_DONE default

    for s in (a1, a2, c): spec.add_step(s)
    spec.validate()
    scheduler = DefaultScheduler(spec, max_concurrency=4)
    summary = await scheduler.run(executor=InProcessExecutor(4), registry=DefaultHandlerRegistry())

    print("\n=== SUMMARY example3 (ALL_DONE with one fail) ===")
    for k, v in summary.statuses.items(): print(k, v)
    if summary.failures:
        print("\nFailures:")
        for sid_, err in summary.failures:
            print(f"- {sid_}: {err}")


async def example4() -> None:
    """
    ALL_SUCCESS: אחד ה-upstreams נכשל → ה-downstream יידלג (SKIPPED).
    צפי: a1=FAILED, a2=SUCCESS, c=SKIPPED
    """
    spec = WorkflowSpec()
    a1 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "x@example.com", "subject": "A1", "fail": True, "error": "boom"})
    a2 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "y@example.com", "subject": "A2"})
    c = Step(sid("update"), StepType.UPDATE_GRANT_STATUS,
             deps={a1.id, a2.id},
             params={"grant_id": 502, "new_status": "notified"},
             trigger_rule=TriggerRule.ALL_SUCCESS)

    for s in (a1, a2, c): spec.add_step(s)
    spec.validate()
    scheduler = DefaultScheduler(spec, max_concurrency=4)
    summary = await scheduler.run(executor=InProcessExecutor(4), registry=DefaultHandlerRegistry())

    print("\n=== SUMMARY example4 (ALL_SUCCESS with one fail -> SKIPPED) ===")
    for k, v in summary.statuses.items(): print(k, v)
    if summary.failures:
        print("\nFailures:")
        for sid_, err in summary.failures:
            print(f"- {sid_}: {err}")


async def example5() -> None:
    """
    ANY_SUCCESS: שני upstreams, אחד נכשל ואחד הצליח → downstream ירוץ.
    צפי: e1=FAILED, e2=SUCCESS, u=SUCCESS
    """
    spec = WorkflowSpec()
    e1 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "a@example.com", "subject": "E1", "fail": True, "error": "boom"})
    e2 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "b@example.com", "subject": "E2"})
    u = Step(sid("update"), StepType.UPDATE_GRANT_STATUS,
             deps={e1.id, e2.id},
             params={"grant_id": 503, "new_status": "advance"},
             trigger_rule=TriggerRule.ANY_SUCCESS)

    for s in (e1, e2, u): spec.add_step(s)
    spec.validate()
    scheduler = DefaultScheduler(spec, max_concurrency=4)
    summary = await scheduler.run(executor=InProcessExecutor(4), registry=DefaultHandlerRegistry())

    print("\n=== SUMMARY example5 (ANY_SUCCESS with one success) ===")
    for k, v in summary.statuses.items(): print(k, v)
    if summary.failures:
        print("\nFailures:")
        for sid_, err in summary.failures:
            print(f"- {sid_}: {err}")


async def example6() -> None:
    """
    NONE_FAILED: מאפשר SKIPPED ב-upstream כל עוד אין FAILED ישיר.
    נבנה מצב שבו B נהיה SKIPPED (בגלל כשל upstream שלו), אבל ההורה הישיר של C לא FAILED.
    מבנה:
      A1 (FAIL) ──┐
                  ├─> B (ALL_SUCCESS) →  (יהפוך ל-SKIPPED כי A1 נכשל)
      A2 (SUCCESS)┘
      C (NONE_FAILED) תלוי ב-[B, A2] → אמור לרוץ (אין FAILED ישיר, יש SKIPPED+SUCCESS)
    צפי: A1=FAILED, A2=SUCCESS, B=SKIPPED, C=SUCCESS
    """
    spec = WorkflowSpec()
    a1 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "x@example.com", "subject": "A1", "fail": True, "error": "boom"})
    a2 = Step(sid("email"), StepType.SEND_EMAIL,
              params={"to": "y@example.com", "subject": "A2"})

    b = Step(sid("email_mid"), StepType.SEND_EMAIL,
             deps={a1.id},
             params={"to": "mid@example.com", "subject": "B via A1"},
             trigger_rule=TriggerRule.ALL_SUCCESS)

    c = Step(sid("update"), StepType.UPDATE_GRANT_STATUS,
             deps={b.id, a2.id},
             params={"grant_id": 504, "new_status": "finalized"},
             trigger_rule=TriggerRule.NONE_FAILED)

    for s in (a1, a2, b, c): spec.add_step(s)
    spec.validate()
    scheduler = DefaultScheduler(spec, max_concurrency=4)
    summary = await scheduler.run(executor=InProcessExecutor(4), registry=DefaultHandlerRegistry())

    print("\n=== SUMMARY example6 (NONE_FAILED allows SKIPPED parents) ===")
    for k, v in summary.statuses.items(): print(k, v)
    if summary.failures:
        print("\nFailures:")
        for sid_, err in summary.failures:
            print(f"- {sid_}: {err}")


if __name__ == "__main__":
    ex = (sys.argv[1] if len(sys.argv) > 1 else "example1").lower()
    ex = "example6"
    table = {
        "example1": example1,
        "example2": example2,
        "example3": example3,
        "example4": example4,
        "example5": example5,
        "example6": example6,
    }
    if ex not in table:
        print(f"Unknown example '{ex}'. Options: {', '.join(table.keys())}")
        sys.exit(1)
    asyncio.run(table[ex]())