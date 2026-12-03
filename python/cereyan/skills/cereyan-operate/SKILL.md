---
name: cereyan-operate
description: Operate a running cereyan server through its MCP tools - start and follow runs of Python flows, diagnose a failed run, find out why a run is not starting, rerun from a failure, backfill a date range, manage schedules, and answer paused runs. Use when the user asks about cereyan flows, runs, schedules, backfills, the queue, or a failed or stuck pipeline.
---

# Operate cereyan

Cereyan runs Python pipelines. You operate it through the MCP tools of its server. This guide says which tool to reach for and in what order. Each tool's own description states its arguments.

## Vocabulary

| Word | Means |
|---|---|
| Flow | A Python function registered with the server, identified by project and name. `list_flows` shows them. |
| Run | One execution of a flow, with parameters. It has an integer `id` and a generated name. |
| Task run | One call of a task inside a run. `get_run` lists them. |
| Schedule | What creates runs of a flow over time: cron, interval, rrule or continuous. |
| Backfill | One run per value of a date parameter over a range. |
| Rule | Reacts to an event (`run.failed`, or a custom one) with actions. |

When a flow name exists in several projects, pass `project`, or write the flow as `project/name`.

## States, and the tool for each

`get_run` returns `run.state` with a `type`, a `name` and often a `message`. The name equals the type unless it is a sub-state.

| State | What it means | What to do |
|---|---|---|
| `Scheduled` | Waiting for its time | Nothing; `list_upcoming_runs` shows when |
| `Scheduled` / `Late` | Its time passed and it has not started | `queue_status` |
| `Scheduled` / `AwaitingResource` | Held by a resource or a concurrency cap | `queue_status`, then `list_resources` |
| `Scheduled` / `AwaitingRetry` | Failed and waiting out its retry delay | Wait, or read `run_logs` |
| `Pending` | Handed to an engine, not yet executing | Brief; if it lasts, `server_health` |
| `Running` | Executing | `run_logs` with `order: "desc"` |
| `Paused` | Waiting for an answer, a message, a time or an event | See "Paused runs" |
| `Cancelling` | Asked to stop | Wait; it becomes `Cancelled` within the grace period |
| `Completed` | Finished | `list_artifacts` with `run_id` for what it produced |
| `Failed` | The code raised or timed out (`TimedOut`) | See "Diagnose a failed run" |
| `Crashed` | The engine process died | The server reruns it by itself up to the flow's limit; diagnose if it keeps happening |
| `Cancelled` | Stopped on request | `rerun_run` if it should run after all |

## Start and follow a run

1. `list_flows` to find the flow and read its `parameter_schema`.
2. `run_flow` with `flow` and `parameters`. It returns at once with the run; it does not wait. `conflict: true` means the flow's unique key already has a run, and that run is the one returned.
3. `get_run` until the state type is `Completed`, `Failed`, `Cancelled` or `Crashed`. Leave a few seconds between calls.
4. For progress, `run_logs` with `order: "desc"` and a small `limit` returns the newest lines.

`run_flow` takes `at` or `delay_seconds` for a run that should start later. Do not create a schedule to run a flow once.

## Diagnose a failed run

1. `explain_failure` with the run id: the verdict, the failed task runs, the last warning-and-above log lines and the run's events, in one call.
2. If one task failed and you need more, `get_task_run` with its id for its state, message and last lines.
3. If the log lines are not enough, `run_logs` with `search` for a term, or `order: "desc"` to read back from the end. `next_cursor` goes back in as `cursor` for the next page.
4. If the flow used to work, find the last good run with `list_runs` (`flow`, `state_type: "Completed"`) and call `compare_runs` with the good run as `run_id` and the failed one as `other_run_id`. It reports the first task that diverged and the parameters that changed.
5. `get_flow_source` when you need to read the code. `check_flows` when the failure looks like an import or registration problem.

Report the cause in a sentence or two and one next step. Do not rerun before you know whether the cause is in the code, the data or the environment.

## A run that is not starting

1. `get_run`: a state name of `AwaitingRetry` or a `scheduled_time` in the future explains itself.
2. `queue_status`: find the run in `in_line`. `can_start: false` comes with a `reason`:

| Reason | Means | Look at |
|---|---|---|
| `max_concurrent` | Another run of the flow holds its slot | `running` in the same response |
| `resource:<name>` | A named resource is fully in use | `list_resources` |
| `backfill concurrency` | Its backfill runs a limited number at once | `get_backfill` |
| `no processor` | Every processor is busy | `running`, then `server_health` |

3. If the run is not in line at all and `paused` is set in the response, the scheduler is paused: `resume_scheduler` ends that, and is a decision for the user.
4. `server_health` shows engines that are not `idle` or `running`, and workers that are offline.

## Run it again

| Situation | Tool |
|---|---|
| A run failed part-way and its completed tasks should not run again | `rerun_run` with `from: "failure"` |
| Rerun everything, linked to the original | `rerun_run` with `from: "start"` |
| Rerun one task and everything after it | `rerun_run` with `from` set to the task's dynamic key, such as `transform-0` |
| A fresh run with the same parameters | `rerun_run` without `from` |
| Different parameters | `run_flow` |

## Backfill

1. `backfill` with `flow`, `parameter`, `start` and `end`. It is a dry run by default and creates nothing.
2. Check `runs`, `first` and `last` in the result. A surprising count means a wrong range or interval: stop and ask.
3. Call it again with `dry_run: false`. Note the backfill id.
4. `get_backfill` for progress by state. `cancel_backfill` stops it.

`missing_only: true` leaves out values whose latest run completed. `values` takes an explicit list instead of a range. `force: true` makes the runs ignore caches and existing targets; use it only when asked to restate.

## Schedules

`list_schedules` shows each schedule's `source`:

| Source | Edit | Delete |
|---|---|---|
| `code` (declared in the flow's Python) | Lasts until the server restarts, then the declaration applies again; the result says so | Refused. Use `pause_schedule`, which lasts, or change the code |
| `ui` or `mcp` | Lasts | Allowed |

- `create_schedule` returns `next_fires`. Read them before you report success: they show whether the cron expression and timezone mean what was intended.
- `list_upcoming_runs` shows the fires ahead. `skip_schedule_fires` skips given fires or the next N; `unskip_schedule_fire` restores one. Times are microseconds since the epoch, as `list_upcoming_runs` gives them.
- A continuous schedule runs again `delay` after each run ends. `run_schedule_now` starts its waiting run at once. It has no fire times to skip.
- `pause_scheduler` stops every schedule at once and `resume_scheduler` ends that. Both affect the whole server: use them only when asked.

## Paused runs

`list_waiting_runs` lists paused runs with what each waits for in `pending`.

| `state.name` | It waits for | Answer with |
|---|---|---|
| `Paused`, `pending.topic` is `input` | An answer to the question in `pending.prompt` | `resume_run` with `input` |
| `Paused`, another `pending.topic` | A message on that topic | `send_message` with `topic` and `payload` |
| `Sleeping`, `AwaitingEvent`, `AwaitingTarget` | A time, an event, or a file to exist | Nothing; `emit_event` when the event is a custom one you were asked to send |
| `InDoubt` | Whether an interrupted side effect happened | Ask the user; never guess |

An answer is a decision. Answer a paused run only with what the user gave you or what the prompt lets you determine from facts.

## Before you change anything

- Tools marked read-only change nothing. The others take effect at once, and nothing is undone automatically.
- `cancel_run`, `cancel_backfill`, `delete_schedule`, `set_variable` and `delete_variable` are destructive: confirm the target with a read first (`get_run`, `get_backfill`, `list_schedules`, `list_variables`).
- `list_variables` never returns a secret's value, and you cannot read one back after `set_variable`.
- `emit_event` records custom events only. It can set off rules: check `list_rules` for what matches the name first.
- Runs you start are recorded as created by `mcp:<client>`. `list_runs` shows `created_by`.

## What these tools do not do

Creating or editing rules, defining agents, draining or removing workers, changing the number of processors, deleting runs, and backing up or resetting the database are done in the UI or through the HTTP API. Writing flows is covered by the documentation at `llms-full.txt` on the docs site.
