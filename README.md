# Workflow Engine (Python, asyncio) — V1
- Python ≥ 3.10
- Tested on Python 3.11

Small DAG engine with parallel execution and trigger rules, all in-memory.

## Features
- Steps: `send_email`, `update_grant_status` (mock handlers with `print`)
- DAG with dependencies; parallelism via `max_concurrency`
- Trigger rules: `all_done` (default), `all_success`, `any_success`, `none_failed`
- Statuses: `PENDING → READY → QUEUED → RUNNING → (SUCCESS|FAILED|SKIPPED)`
- Logging for QUEUED/RUNNING/SUCCESS/FAILED (+ error in summary)
- Optional executor timeout per run (`timeout_seconds`)

## How it works (Architecture)

      +--------------------+
      |  Builder API (py)  |  ← construct WorkflowSpec in code
      +---------+----------+
                |
                v
      +--------------------+         +---------------------+
      |    WorkflowSpec    |         |      RunState       |
      | (steps + DAG)      |         | (statuses/counters) |
      +---------+----------+         +----------+----------+
                |                               ^
                |                               |
                v                               |
      +--------------------+      events        |
      |     Scheduler      |<-------------------+
      | - owns state       |  StepStarted / StepResult
      | - trigger rules    |                    ^
      +----+-----------+---+                    |
           |           |                        |
           |           v                        |
           |   +--------------+      +----------+----------+
           |   |  task_queue  |----->|      Executor       |
           |   | asyncio.Queue|      | (N workers, handlers)|
           |   +--------------+      +----------------------+
           |                               |
           +-------------------------------+
                               pushes StepStarted / StepResult
                               to result_queue (asyncio.Queue)


## Run
```bash
python run.py example1   # 3 updates → email (ALL_SUCCESS)
python run.py example2   # 2 emails → update (ALL_DONE)
python run.py example3   # ALL_DONE with a failing upstream
python run.py example4   # ALL_SUCCESS → downstream SKIPPED on fail
python run.py example5   # ANY_SUCCESS → downstream runs if one succeeds
python run.py example6   # NONE_FAILED allows SKIPPED upstreams


