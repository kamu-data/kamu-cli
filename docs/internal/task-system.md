# Task System — Architecture

> **Status:** stable; the execution layer under the flow system.
> Type names and paths below are drawn from source — when they drift, treat the source as canonical
> and update this page.

---

## Agent / newcomer quick-start

This page covers two task systems that run side by side. The **flow system's tasks**
(§3–§13) carry all flow work. **`Task` resources** (§14–§18) are declarative resources with a queue
and workers of their own; so far only the test kind `Probe` has a worker. Where the page says "the
task agent" or "a planner", it means the first.

**Mental model of the flow system's tasks.** A **task** is one unit of work — update a dataset, compact it,
reset it, deliver a webhook — kept as an event-sourced aggregate in the `tasks` / `task_events`
tables. A producer (the flow system is the only one) asks the `TaskScheduler` to **create** a task from
a serializable **logical plan**; the task enters the queue. A single **task agent** per process
takes the earliest queued task, marks it running and announces that on the outbox, then asks a
**planner** registered for the plan type to turn the plan into an in-memory **task definition**
(resolved datasets, ingest/transform/compaction plans), and hands that to a **runner** registered
for the definition type. The runner calls core domain services to do the work and returns a
**task outcome** — success with a typed result, failure with a typed error marked recoverable or
not, or cancelled. The agent records the outcome and posts a `TaskProgressMessage::Finished`; the
flow agent consumes it to advance, retry or complete the flow. Planners and runners are plain dill
components discovered by metadata, so this part of the task-system crates knows nothing about
datasets or webhooks.

**Mental model of `Task` resources.** A user applies a manifest; apply resolves the target dataset and
stores an immutable spec. The **task controller** admits the task into the **task queue**, or rejects
it when no worker serves its kind. The **worker agent** of the kind claims the entry, and the worker
does the work and records the outcome in the task's status conditions. Then the task is deleted, and
stays readable until its retention ends. Deleting it earlier cancels it.

**Where to start reading, by intent:**

| You want to… | Start at |
| --- | --- |
| Understand states and transitions | [§3 The task aggregate](#3-the-task-aggregate) |
| Follow one task end to end | [§5 The task agent](#5-the-task-agent) |
| Know which types travel where | [§4 Plans, definitions, outcomes](#4-plans-definitions-outcomes) |
| See what each task type actually does | [§7 Task types](#7-task-types) |
| Know how failures turn into retries | [§8 Failure handling](#8-failure-handling) |
| See how tasks show up in the GraphQL API | [§11 GraphQL API](#11-graphql-api) |
| Add a new task type | [§12 Recipe](#12-recipe-a-new-task-type) |
| Know how a `Task` is admitted, rejected or cancelled | [§17 Task controller](#17-task-controller) |
| Know how the per-kind task queue claims and orders entries | [§14 Task queue](#14-task-queue) |
| Know how a worker agent runs the entries of its kind | [§15 Worker runtime](#15-worker-runtime) |
| Know how a `Task` resource runs, or add a worker | [§18 Running a task](#18-running-a-task) |
| List, follow and cancel `Task` resources | [§16 Task resource](#16-task-resource), "Commands and API" |
| Find the file for X | [§19 Reference map](#19-filecrate-reference-map) |

---

## 1. Purpose & scope

The flow system decides **when** something should happen — on a schedule, on upstream changes, on
a manual trigger, again after a failure. The task system decides nothing about timing: it executes
whatever is queued, in order, and reports how it went. Splitting the two keeps scheduling,
batching and retry policy out of the code that touches datasets, and keeps the execution engine
replaceable (the `executor` metric label is reserved for running tasks on several nodes; see
[metrics.md](metrics.md#task-agent)).

This page covers the task domain, the agent loop, the storage backends, the dataset and webhook
adapters with the core services they call, and the `Task` resource with its queue and workers. Out of
scope, each with its own owner:

| Topic | Owner |
| --- | --- |
| How the agent sleeps and wakes when the queue changes | [wakeup-listeners.md](wakeup-listeners.md) |
| How `TaskProgressMessage` is stored and delivered | [outbox.md](outbox.md) |
| Task agent metrics and alerts | [metrics.md](metrics.md#task-agent) |
| Flow scheduling, retry policies, flow outcomes | [flow-system.md](flow-system.md) |
| What `Task` shares with every resource type: apply, conditions, controllers, retention, the CLI | [resources-framework.md](resources-framework.md) |

---

## 2. Layers and crates

The diagram shows the flow system's tasks; the parts of `Task` resources are in the table and in
[§19](#19-filecrate-reference-map).

```mermaid
flowchart TD
    FLOW["flow system<br/>FlowAgentImpl, flow controllers"]

    subgraph DOMAIN["kamu-task-system (domain)"]
        TYPES["Task aggregate · TaskEvent · LogicalPlan<br/>TaskDefinition · TaskOutcome"]
        TRAITS["TaskScheduler · TaskAgent · TaskDefinitionPlanner · TaskRunner<br/>TaskEventStore · TaskQueueWakeupSource"]
    end

    SVC["kamu-task-system-services<br/>TaskSchedulerImpl, TaskAgentImpl,<br/>TaskAgentMetrics, probe planner/runner"]
    INFRA["kamu-task-system-{inmem,postgres,sqlite}<br/>*TaskEventStore, *TaskQueueWakeupSource"]
    ADS["kamu-adapter-task-dataset<br/>Update / HardCompact / Reset /<br/>ResetToMetadata planners + runners"]
    AWH["kamu-adapter-task-webhook<br/>DeliverWebhook planner + runner"]
    CORE["kamu-core / kamu-datasets services"]
    WH["kamu-webhooks<br/>WebhookDeliveryWorker"]

    FLOW -- "create_task / cancel_task" --> DOMAIN
    DOMAIN -. "TaskProgressMessage (outbox)" .-> FLOW
    SVC -- implements --> TRAITS
    INFRA -- implements --> TRAITS
    ADS -- "planners/runners via dill metadata" --> TRAITS
    AWH -- "planner/runner via dill metadata" --> TRAITS
    ADS -- calls --> CORE
    AWH -- calls --> WH
```

| Crate | Path | Holds |
| --- | --- | --- |
| `kamu-task-system` | `src/domain/task-system/domain` | aggregate, events, state projection, plan/definition/outcome types and their macros, service and repository traits, `TaskProgressMessage`; the queue and worker types, the `Task` resource |
| `kamu-task-system-services` | `src/domain/task-system/services` | `TaskSchedulerImpl`, `TaskAgentImpl`, `TaskAgentMetrics`, `ProbeTaskPlanner`, `ProbeTaskRunner`; the worker runtime and the services of the `Task` resource |
| `kamu-task-system-inmem` / `-postgres` / `-sqlite` | `src/infra/task-system/*` | `TaskEventStore`, `TaskQueueWakeupSource`, `TaskQueueRepository` and `TaskWorkerWakeupSource` per backend |
| `kamu-task-system-repo-tests` | `src/infra/task-system/repo-tests` | the shared `TaskEventStore` and `TaskQueueRepository` suites run against every backend |
| `kamu-adapter-task-dataset` | `src/adapter/task-dataset` | dataset plans, definitions, results, errors, planners, runners |
| `kamu-adapter-task-webhook` | `src/adapter/task-webhook` | webhook delivery plan, definition, error, planner, runner |

The domain crate depends on neither adapter. The CLI app wires everything in `src/app/cli/src/app.rs`
(`register_dependencies` of the services crate and both adapters, plus the
`TaskProgressMessage` dispatcher) and picks the storage backend in `src/app/cli/src/database.rs`.

---

## 3. The task aggregate

`Task` (`domain/src/aggregates/task.rs`) wraps the generic event-sourcing `Aggregate` over
`TaskState`, persisted through `TaskEventStore`. `TaskID` is a `u64` allocated by the store.

### Events

| Event | Raised by | Meaning |
| --- | --- | --- |
| `TaskCreated` | `TaskSchedulerImpl::create_task` | Enters the queue; carries the `LogicalPlan` and optional `TaskMetadata` |
| `TaskRunning` | `TaskSchedulerImpl::try_take` | The agent took it |
| `TaskRequeued` | `TaskAgentImpl` recovery, at startup and at each agent run | A run interrupted by a crash, a shutdown or an agent restart goes back to the queue |
| `TaskCancelled` | `TaskSchedulerImpl::cancel_task` | Cancellation requested |
| `TaskFinished` | `TaskAgentImpl` | Final outcome recorded |

### State machine

Status is derived, not stored in the projection: `Finished` if an outcome exists, else `Running` if
`ran_at` is set, else `Queued`.

```mermaid
stateDiagram-v2
    [*] --> Queued: TaskCreated
    Queued --> Running: TaskRunning<br/>(no cancellation requested)
    Queued --> Finished: TaskCancelled<br/>(outcome = Cancelled)
    Running --> Queued: TaskRequeued<br/>(recovery, no cancellation requested)
    Running --> Running: TaskCancelled<br/>(only sets cancellation_requested_at)
    Running --> Finished: TaskFinished(outcome)
    Finished --> [*]
```

| From | Event | Result |
| --- | --- | --- |
| Queued | `TaskRunning` | Running, unless cancellation was requested |
| Queued | `TaskCancelled` | Finished with `TaskOutcome::Cancelled` at once — no executor will ever pick it up |
| Running | `TaskCancelled` | Still Running; only `cancellation_requested_at` is set. A run is never interrupted |
| Running | `TaskFinished` | Finished with the given outcome — which may differ from `Cancelled` even if cancellation was requested |
| Running | `TaskRequeued` | Queued again (`ran_at` cleared), unless cancellation was requested |
| any other | any | `ProjectionError` |

`Task::can_cancel` is true for queued or running tasks without a pending cancellation;
`cancel_task` on anything else returns the state unchanged, so it is idempotent.

`TaskEvent::next_status` / `status_after` compute the status an event batch leads to; the
SQL backends use them to maintain the denormalized `tasks.task_status` column without loading the
aggregate (see [§9](#9-storage-backends)).

### Metadata

`TaskMetadata` is a free-form string map stored on `TaskCreated` and copied into every progress
message. The flow system stores `METADATA_TASK_FLOW_ID` there; that is the only link from a task
back to its flow.

---

## 4. Plans, definitions, outcomes

A task passes through three representations. Each is a type-erased envelope in the domain crate
plus typed payload structs in the adapters, generated by macros.

| Stage | Envelope | Typed payloads made with | Lives | Identified by |
| --- | --- | --- | --- | --- |
| What to do | `LogicalPlan { plan_type, payload: Value }` | `logical_plan_struct!` → `TYPE_ID`, `into_logical_plan`, `from_logical_plan` | persisted in `TaskCreated` | `plan_type`, e.g. `"UpdateDataset"` |
| How to do it now | `TaskDefinition` (boxed `dyn TaskDefinitionInner`, downcast by type) | `task_definition_struct!` → `TASK_TYPE` | memory only, for one run | `task_type`, e.g. `"dev.kamu.tasks.dataset.update"` |
| How it went | `TaskOutcome::{Success(TaskResult), Failed(TaskError), Cancelled}` | `task_result_struct!`, `task_result_enum!`, `task_error_enum!` (with a fixed `recoverable` flag) | persisted in `TaskFinished`, sent in `TaskProgressMessage` | `result_type` / `error_type` |

Why the split:

- **The logical plan is durable and small.** It holds only IDs and options, so a task queued
  long ago still means the same thing; JSON as `{ "<plan_type>": payload }`.
  `LogicalPlan::dataset_id()` reads a `dataset_id` field from any payload for the store's
  per-dataset index.
- **The definition is computed at run time.** It holds what the planner computed when the task runs
  — the dataset's current handle, the `DatasetUpdateJob` kind — not what was known when it was
  queued. It is never serialized.
- **The outcome is typed but opaque to the task system.** `TaskResult::empty()` and
  `TaskError::empty_recoverable()` / `empty_unrecoverable()` exist for outcomes with nothing to
  report; the flow controllers downcast results and errors with `from_task_result` /
  `from_task_error`. The `recoverable` flag is the one property the flow system reads generically
  (see [§8](#8-failure-handling)).

A stored `TaskError` is a map of its error type to the payload, plus a required `recoverable`
flag.

### Dispatch

Planners and runners register through dill metadata, and the agent picks the first match:

| Trait | Metadata | Matched against |
| --- | --- | --- |
| `TaskDefinitionPlanner::prepare_task_definition(task_id, &LogicalPlan)` | `TaskDefinitionPlannerMeta { logic_plan_type }` | `LogicalPlan::plan_type` |
| `TaskRunner::run_task(TaskDefinition)` | `TaskRunnerMeta { task_type }` | `TaskDefinition::task_type()` |

---

## 5. The task agent

`TaskAgentImpl` (`services/src/task_agent_impl.rs`) is a singleton `BackgroundAgent`, run by the
API server's `BackgroundAgentHost` together with the other background agents
([background-agents.md](background-agents.md)).
It runs **one task at a time, in-process**. There is no concurrency limit to configure because
there is no concurrency.

### Startup recovery

`InitOnStartup` job `JOB_KAMU_TASKS_AGENT_RECOVERY` runs before the loop, for every command that
runs startup jobs:

1. Pre-registers the `task_agent_task_duration_seconds` label sets for every plan type that has a
   planner.
2. In one transaction, pages through tasks in `Running` state (100 at a time, always re-reading page one, since each
   handled task leaves the set). A task with a pending cancellation is finished as `Cancelled`
   and a `TaskProgressMessage::Finished` is posted; every other one is requeued with
   `TaskRequeued`.

`run()` repeats step 2 before its loop, so a restart by the host after a failure in the middle of
a task requeues that task too; at a server's first run it finds nothing left. An internal error or a
panic while planning or running a task, such as a plan type with no planner, finishes the task as
a recoverable failure instead of failing the agent: a restart would requeue that task first, and no
other task would ever run.

Requeued tasks keep their ID and plan, so a crash costs a re-run, not a lost task. Runners must
therefore tolerate being re-run after a partial first attempt. The dataset runners do, because
`HEAD` moves in a single short transaction at the very end
(see [§7](#who-moves-head)); a webhook may be delivered twice.

### One iteration

`run()` creates one wakeup listener for the agent's whole life, then takes and runs one task at a
time. Any error ends the run, and the host restarts it. A shutdown ends the wait for a task; a task
taken is always run. One iteration:

```mermaid
sequenceDiagram
    participant A as TaskAgentImpl
    participant W as WakeupListener
    participant S as TaskScheduler
    participant ES as TaskEventStore
    participant O as Outbox
    participant P as TaskDefinitionPlanner
    participant R as TaskRunner

    loop until a task is taken
        note over A: shutdown requested → run() returns Ok
        rect rgba(100, 150, 255, 0.15)
            note over A,O: transaction: take_next_task
            A->>S: try_take()
            S->>ES: try_get_queued_task() — earliest Queued by task_id
            S->>ES: load Task, not Queued → ConcurrentModification
            S->>ES: task.run(now), save — optimistic on last_event_id
            A->>O: TaskProgressMessage::Running
        end
        alt ConcurrentModification
            note over A: rolled back, retry at once
        else nothing queued
            A->>W: wait_wake_until_shutdown(max_listening_timeout, min_debounce_interval)
            note over A,W: shutdown during the wait → run() returns Ok
        end
    end

    note over A: metrics.on_task_started<br/>root span "TaskAgent::run_task", no transaction
    A->>P: prepare_task_definition(task_id, logical_plan)
    P-->>A: TaskDefinition (Failed(e) → Failed(e), Internal → Failed(empty_recoverable))
    A->>R: run_task(definition)
    R-->>A: TaskOutcome (Err → Failed(empty_recoverable))

    rect rgba(100, 150, 255, 0.15)
        note over A,O: transaction: finish_task
        A->>ES: task.update() — picks up a cancellation that arrived mid-run
        A->>ES: task.finish(now, outcome), save
        A->>O: TaskProgressMessage::Finished
    end
    note over A: metrics.on_task_finished
```

The planner and runner are the first ones registered for the plan type and the definition's task
type ([§4](#dispatch)).

Notes on the loop:

- **FIFO by `task_id`.** No priorities, no per-dataset fairness. A long ingest blocks every task
  behind it; the "Task stuck" alert in [metrics.md](metrics.md#4-recommended-alerts) exists for
  that.
- **Waking up.** Creating or requeuing a task signals the queue's wakeup channel; signals are only
  hints, so after any wakeup the agent re-queries the store. The per-backend mechanisms are in
  [wakeup-listeners.md](wakeup-listeners.md#3-inventory). The listener beats its heartbeat only
  while idle or taking a task, not while running one.
- **Several agents on one database are safe.** Two processes taking the same task both write
  `TaskRunning` against the same `last_event_id`; one save fails with a concurrent modification,
  its transaction rolls back, and it moves on to the next queued task.
- **Cancellation is cooperative only for queued tasks.** A running task always runs to completion;
  `finish_task` records the runner's outcome, not `Cancelled`.
- **`run_single_task`** (`TaskAgent` trait) runs exactly one iteration; tests use it to drive the
  agent deterministically.

---

## 6. Transactions

The agent itself is not transactional; it opens short transactions around state changes, and the
heavy work runs between them. This keeps long ingests from holding a database transaction open.

| Step | Transaction | Opened by |
| --- | --- | --- |
| Recover running tasks | one for the whole recovery | `transactional_method2` on `recover_running_tasks` |
| Take a task + post `Running` | one per attempt | a `transaction!` block in `take_task`, around `take_next_task` |
| Plan the task | the planner's choice — dataset planners open their own | a `transactional_method*` macro in each dataset planner |
| Run the task | the runner's choice — dataset runners run a job, which opens its own ([§7](#7-task-types)) | runner |
| Record outcome + post `Finished` | one | a `transaction!` block in `run_taken_task`, around `finish_task` |

Since the progress messages are posted in the same transaction as the event that causes them, a
task is `Running` if and only if its `Running` message exists, and likewise for `Finished`
([outbox.md](outbox.md#1-purpose--scope) explains the guarantee).

Dataset planners keep only handles and options in the definition, nothing read in their
transaction. Each dataset runner runs the job of its operation
([dataset-operations.md](dataset-operations.md#1-components)), which re-resolves the dataset in
transactions of its own and holds none while it works.

`TaskSchedulerImpl` itself opens no transactions: `create_task`, `cancel_task` and `try_take` run in
the caller's, which is how the flow system creates a task atomically with the flow event that
records it.

---

## 7. Task types

| Logical plan (`plan_type`) | Definition (`task_type`) | Planner → Runner | Created by flow controller |
| --- | --- | --- | --- |
| `LogicalPlanDatasetUpdate` (`UpdateDataset`) | `dev.kamu.tasks.dataset.update` | `UpdateDatasetTaskPlanner` → `UpdateDatasetTaskRunner` | ingest and transform |
| `LogicalPlanDatasetHardCompact` (`HardCompactDataset`) | `dev.kamu.tasks.dataset.hard_compact` | `CompactionDatasetTaskPlanner` → `CompactionDatasetTaskRunner` | compact |
| `LogicalPlanDatasetReset` (`ResetDataset`) | `dev.kamu.tasks.dataset.reset` | `ResetDatasetTaskPlanner` → `ResetDatasetTaskRunner` | reset |
| `LogicalPlanDatasetResetToMetadata` (`ResetDatasetToMetadata`) | `dev.kamu.tasks.dataset.reset_to_metadata` | `CompactionDatasetTaskPlanner` → `CompactionDatasetTaskRunner` | reset to metadata |
| `LogicalPlanWebhookDeliver` (`DeliverWebhook`) | `dev.kamu.tasks.webhook.deliver` | `DeliverWebhookTaskPlanner` → `DeliverWebhookTaskRunner` | webhook deliver |
| `LogicalPlanProbe` (`Probe`) | `dev.kamu.tasks.probe` | `ProbeTaskPlanner` → `ProbeTaskRunner` | system GC (a no-op placeholder), tests |

The `plan_type` and `task_type` strings and the result/error `TYPE_ID`s are persisted or matched at
run time; renaming one breaks stored history or dispatch. Use the `kamu-renaming-a-concept` skill
before touching them.

### Who moves `HEAD`

Every dataset task runs the job of its operation, the same job `kamu pull` and the CLI commands
run, and follows the plan, execute, commit shape of
[dataset-operations.md](dataset-operations.md#2-plan-execute-commit): the core service writes blocks
with no transaction open, and the job moves `HEAD` in a short transaction with a CAS. Reset is the
exception: `ResetJob` plans and moves `HEAD` through `ResetExecutor` in one transaction.

`runners/task_failure_outcomes.rs` turns a commit that did not happen into the task's outcome, for every
dataset runner:

| Commit | Task outcome |
| --- | --- |
| `HEAD` moved by another writer | recoverable `TaskErrorDatasetCommit::RefMoved`, with the expected and actual heads |
| Dataset deleted | unrecoverable, empty |
| Moving `HEAD` not allowed | unrecoverable, empty |

The read models catch up from `DatasetReferenceMessage`, not from the task
([dataset-reset.md](dataset-reset.md#7-after-a-history-rewrite)).

### 7.1 Update dataset

One logical plan serves both ingest and transform flows: `LogicalPlanDatasetUpdate { dataset_id,
fetch_uncacheable }`. The dataset decides what "update" means.

**Planning** (`UpdateDatasetTaskPlanner`, one transaction):
`PullRequestPlanner::build_pull_plan(PullRequest::local(id), non-recursive)` yields one
`PullPlanIterationJob` — `Ingest`, `Transform` or `Sync`, chosen as described in
[dataset-pull.md](dataset-pull.md#53-turning-items-into-jobs) — stored in the definition as a
`DatasetUpdateJob` with the ingest and sync options. The job keeps only the target's handle (and,
for a sync, the remote ref): the runner plans the work itself when it runs, so the definition holds
no writer state, no environment variable values and nothing read from a remote. A pull plan that
syncs into a dataset that does not exist yet fails planning unrecoverably. Any other planning error
fails the task with an empty error whose recoverability is `PullError::is_recoverable()`
([dataset-pull.md](dataset-pull.md#9-results-and-errors)).

**Running** (`UpdateDatasetTaskRunner`) runs the job of the definition's kind. Each job plans and
commits in short transactions of its own, re-resolving the dataset by its ID:

- **Ingest** — `PollingIngestJob` plans the ingest from the target's current `HEAD` and resolves
  its environment variables in one transaction
  ([polling-ingest.md](polling-ingest.md#4-call-sequence)), runs one iteration of
  `PollingIngestService::ingest` with no transaction open, and moves `HEAD`.
  `Updated { has_more }` means the source has more to fetch: the task does not loop, and the
  ingest flow controller schedules the next iteration if its config sets `fetch_next_iteration`.
- **Transform** — `TransformJob` runs `TransformPlanner::elaborate_transform` from the target's
  current `HEAD` in one transaction
  ([derived-dataset-transform.md](derived-dataset-transform.md#44-transactions)). An up-to-date
  elaboration ends the task with an `UpToDate` result, as does an executor run that appends
  nothing. Otherwise `TransformExecutor::execute_transform` runs with no transaction open, and the
  job moves `HEAD`. The runner never resets the derivative: a diverged input fails the task
  unrecoverably, and the transform flow controller decides what to do about it.
- **Sync** — `SyncFromJob` reads the destination's `HEAD` in one transaction, copies blocks and
  objects from the remote with `SyncService::sync_from` without moving `HEAD` and with no
  transaction open, and moves `HEAD` in a transaction of its own.

On success the result is `TaskResultDatasetUpdate::Updated` with the old and new heads and the
`increment` (block and record counts and the new watermark), which the flow controllers use to
trigger downstream flows. When nothing changed the result is `UpToDate` with the operation's
reason.

Other planning and execution errors classify themselves with `is_recoverable()`, and the runner
turns the flag into an empty recoverable or unrecoverable failure. The classification of each error
is owned by its domain doc: ingest in [polling-ingest.md](polling-ingest.md#10-errors),
transform in [derived-dataset-transform.md](derived-dataset-transform.md#9-errors), sync in
[dataset-sync.md](dataset-sync.md#11-committing-validation-and-errors). Outcomes the runner decides
itself:

| Error | Outcome |
| --- | --- |
| Ingest, transform or sync: `HEAD` moved after planning (the CAS fails when moving it) | recoverable, typed `TaskErrorDatasetCommit::RefMoved` with the expected and actual heads |
| Transform elaboration: `InvalidInputInterval` | unrecoverable, typed `TaskErrorDatasetUpdate::InputDatasetCompacted` |
| Transform elaboration: `InputNotPulled` | not an error: the task ends with an `UpToDate` result |
| The dataset was deleted after the task was scheduled | unrecoverable, empty |
| Moving `HEAD` is not allowed | unrecoverable, empty |

### 7.2 Hard compaction and reset to metadata

Both run the compaction services and differ only in `CompactionOptions::keep_metadata_only`:
`false` for hard compaction (root datasets only), `true` for reset to metadata (any kind). What the
planner and executor do is owned by
[dataset-hard-compaction.md](dataset-hard-compaction.md#5-planning); what reset to metadata keeps,
by [dataset-reset.md](dataset-reset.md#6-reset-to-metadata).

**Planning** (`CompactionDatasetTaskPlanner`, one transaction): resolves the dataset's handle and
stores it in the definition, with the limits from the logical plan (planner defaults when absent;
reset to metadata passes none, and they do not matter when no data is kept). A dataset deleted
since the task was scheduled fails unrecoverably.

**Running**: one runner, `CompactionDatasetTaskRunner`, is registered for both task types and
picks the options and the result type by `task_type`. It runs `CompactionJob`, which plans, merges
with no transaction open and moves `HEAD` by CAS, and returns `TaskResultDatasetHardCompact` /
`TaskResultDatasetResetToMetadata` carrying the `CompactionResult`. A planning error fails the task
as `CompactionPlanningError::is_recoverable()` says: `InvalidDatasetKind` (only roots are
compacted) and `Access` unrecoverably, an internal error recoverably. Any executor error is a
recoverable empty failure; a failed commit becomes an outcome as in
[Who moves `HEAD`](#who-moves-head).

Compaction rewrites history, so derivative datasets that consumed the old blocks can no longer
continue incrementally; that is what `InputDatasetCompacted` in [§7.1](#71-update-dataset)
reports.

### 7.3 Reset

**Planning** (`ResetDatasetTaskPlanner`, one transaction): resolves the dataset's handle, which
forms the definition with the new and old heads from the logical plan. A dataset deleted since the
task was scheduled fails the task unrecoverably.

**Running** (`ResetDatasetTaskRunner`): runs `ResetJob`, which in one transaction calls
`ResetPlanner::plan_reset` ([dataset-reset.md](dataset-reset.md#5-reset-to-a-block)) and
`ResetExecutor::execute`, which moves `HEAD` by CAS on the planned `old_head`.

| Error | Becomes |
| --- | --- |
| `OldHeadMismatch` — `HEAD` is not at the expected old head | typed `TaskErrorDatasetReset::OldHeadMismatch` with the expected and actual heads, unrecoverable: the expected old head is part of the request, so a retry fails the same way |
| `SetReferenceFailed(BlockNotFound)` — the target block is not in the dataset's block store | typed `TaskErrorDatasetReset::ResetHeadNotFound`, unrecoverable |
| The dataset was deleted after planning | empty, unrecoverable |
| `SetReferenceFailed(CASFailed)` — `HEAD` moved after planning | typed `TaskErrorDatasetCommit::RefMoved`, recoverable |
| `Access` or `SetReferenceFailed(Access)` — the principal may not reset the dataset | empty, unrecoverable |
| An internal planning error, `SetReferenceFailed(Internal)`, `Internal` | empty, recoverable |

The success result is `TaskResultDatasetReset { reset_result: ResetResult { old_head, new_head } }`.

### 7.4 Webhook delivery

**Planning** (`DeliverWebhookTaskPlanner`, no database access) copies the subscription ID, event
type, payload and watermark from the logical plan into `TaskDefinitionWebhookDeliver`, adding the
task ID.

**Running**: `DeliverWebhookTaskRunner` generates a fresh `WebhookDeliveryID` and calls
`WebhookDeliveryWorker::deliver_webhook`, which signs, sends and records the delivery in its own
transactions ([webhooks.md](webhooks.md#6-delivery)).

| Error | Becomes |
| --- | --- |
| `UnsuccessfulResponse`, `FailedToConnect`, `ConnectionTimeout` | typed `TaskErrorWebhookDelivery`, **recoverable**, carrying the target URL |
| internal errors | empty, recoverable |

Every delivery failure is recoverable, so the flow retries it as a new task when its retry policy
allows ([flow-system.md](flow-system.md#webhook-delivery)); the delivery worker
itself never retries and never changes the subscription. Marking a subscription unreachable after
repeated failures is the flow system's job ([flow-system.md](flow-system.md#webhook-delivery)).

### 7.5 Probe

`ProbeTaskPlanner` fails planning with `fail_planning_with` if given. `ProbeTaskRunner` sleeps for
`busy_time` if given, then returns `end_with_outcome` or an empty success. Tests use it to script
outcomes; the system GC flow uses it as a placeholder task.

---

## 8. Failure handling

Every failure becomes a `TaskOutcome::Failed(TaskError)`; what differs is how much detail the
error carries and whether it is recoverable.

| Where it fails | Becomes |
| --- | --- |
| Planner returns `PrepareTaskDefinitionError::Failed(error)` (dataset gone, pull plan cannot be built, …) | `Failed(error)`; the runner is not called |
| Planner returns `PrepareTaskDefinitionError::Internal` | `Failed(empty_recoverable)`, logged by the agent |
| Runner returns `Err(InternalError)` | `Failed(empty_recoverable)`, logged by the agent |
| Runner maps a domain error to a typed error | `Failed(<TypedError>.into_task_error())` with the type's fixed `recoverable` flag |
| Runner maps a domain error to an empty error | `Failed(empty_recoverable)` or `Failed(empty_unrecoverable)` |
| No planner or runner registered for the type | **`InternalError` out of the agent loop** — see [§13](#13-testing--gotchas) |
| Storage error while taking or finishing | `InternalError` out of the agent loop |

The `recoverable` flag is the task system's whole say in what happens next:

- **Recoverable** — a retry could succeed: network, engine provisioning, commit races, internal
  errors.
- **Unrecoverable** — a retry would fail the same way: bad query, schema mismatch, missing
  parameter, an input dataset compacted under a transform, a reset target HEAD that no longer
  exists.

The task system never retries by itself. Whether a recoverable failure is retried (as a new task),
and what an unrecoverable one does to the flow's trigger, is decided by the flow system
([flow-system.md](flow-system.md#9-flow-process-state)).

The per-type mapping of domain errors to recoverable / unrecoverable is in [§7](#7-task-types).

---

## 9. Storage backends

All backends implement `TaskEventStore` (the generic `EventStore<TaskState>` plus queue queries)
and `TaskQueueWakeupSource`.

| Query | Purpose |
| --- | --- |
| `new_task_id` | allocate an ID before the first event |
| `try_get_queued_task` | earliest `Queued` task by `task_id` |
| `get_running_tasks` | startup recovery |
| `get_count_running_tasks`, `get_tasks_by_dataset` / `get_count_tasks_by_dataset` | exercised only by tests |

### Postgres and SQLite

Two tables: `task_events` (the event log, JSON payload, `event_type` from `TaskEvent::typename`)
and `tasks`, a denormalized row per task with `dataset_id`, `task_status` and `last_event_id`.
`task_status` is indexed for non-finished tasks, which keeps `try_get_queued_task` cheap however
long the history grows.

`save_events`, in the caller's transaction:

1. On `TaskCreated`, inserts the `tasks` row as `queued` with `last_event_id = NULL` (and fails if
   the caller claimed a previous event).
2. Inserts the events, returning the last `event_id`.
3. Updates the `tasks` row with the new status and `last_event_id`, **only if** the stored
   `last_event_id` equals the one the aggregate was loaded at. Zero rows updated means a concurrent
   modification. The new status is computed from the events: since the stored status is not read
   first, both candidates (`status_after(events, Running)` and `status_after(events, Queued)`) are
   passed and a `CASE` on the current value picks one. That matters only for `TaskCancelled`,
   whose effect depends on whether the task is running.

ID allocation differs: Postgres uses the `task_id_seq` sequence; SQLite inserts into a `task_ids`
table with `AUTOINCREMENT`.

Wakeups: on Postgres, triggers on `tasks` call `pg_notify('tasks_queued')` on insert and on an
update that moves `task_status` to `queued`; on SQLite, a polling hub watches the highest
`task_events.event_id` among `TaskEventCreated` / `TaskEventRequeued` events. Details in
[wakeup-listeners.md](wakeup-listeners.md).

### In-memory

`InMemoryTaskEventStore` is a singleton over the generic `InMemoryEventStore`, with a
`BTreeMap<TaskID, TaskStatus>` index (ordered, so "earliest queued" is a scan from the start) and a
dataset index. Indexes update only after the inner save passed its concurrency check, and a
`TaskCreated` or `TaskRequeued` signals the in-memory wakeup hub.

---

## 10. Integration with the flow system

The flow system is the only producer and the only consumer of tasks. The task system does
not depend on it; the whole contract is:

| Task system offers | Used by the flow system for |
| --- | --- |
| `TaskScheduler::create_task(plan, metadata)` in the caller's transaction | starting an attempt; the flow ID travels in `TaskMetadata` |
| `TaskScheduler::cancel_task` | aborting a flow ([§3](#3-the-task-aggregate) covers what cancellation does) |
| `TaskProgressMessage::{Running, Finished}` on the outbox | advancing, retrying or completing the flow |
| `TaskOutcome` with the `recoverable` flag | deciding whether to retry ([§8](#8-failure-handling)) |

One attempt of a flow, end to end:

```mermaid
sequenceDiagram
    participant F as Flow agent
    participant S as TaskScheduler
    participant A as Task agent
    participant R as Planner and runner
    participant O as Outbox

    rect rgba(100, 150, 255, 0.15)
    F->>S: create_task(plan, flow ID)
    end
    rect rgba(100, 150, 255, 0.15)
    A->>S: take the queued task
    A->>O: TaskProgressMessage::Running
    end
    O-->>F: on_task_running
    A->>R: plan, then run (own transactions)
    R-->>A: TaskOutcome
    rect rgba(100, 150, 255, 0.15)
    A->>S: record the outcome
    A->>O: TaskProgressMessage::Finished
    end
    O-->>F: on_task_finished: complete, retry or fail the flow
```

How the flow side drives these — activation, the progress consumer, retries, propagation — is
owned by [flow-system.md](flow-system.md#5-life-of-a-flow).

---

## 11. GraphQL API

Tasks are **read-only and reachable only through flows**: there is no task query root, no lookup
by `TaskID`, and no task mutation. Users create, cancel and retry work through flow mutations
([flow-system.md](flow-system.md#12-graphql-api)); the flow agent and the abort helper then call
`TaskScheduler` on their behalf.

### Where tasks appear

| Schema path | Rust | Shows |
| --- | --- | --- |
| `Flow.taskIds: [TaskID!]!` | `queries/flows/flow.rs` | IDs of every attempt, in order |
| `Flow.history` → `FlowEventTaskChanged { taskId, taskStatus, nextAttemptAt, task: Task! }` | `queries/flows/flow_event.rs` | One timeline entry per task status change; `nextAttemptAt` is set when a failed attempt will be retried |
| `Flow.outcome` → `FlowFailedError { reason: TaskFailureReason }` | `queries/flows/flow_outcome.rs` | Why the flow failed, decoded from the final task error |
| `Flow.description` → `…Result` fields | `queries/flows/flow_description.rs` | Typed task results of a successful flow, decoded per result type (below) |

Paths are relative to `src/adapter/graphql/src`. `FlowEventTaskChanged.task` loads the aggregate
straight from `TaskEventStore` (`utils::get_task`), not through `TaskScheduler`.

### Types

| GraphQL type | Built from | Notes |
| --- | --- | --- |
| `Task { taskId, status, cancellationRequested, outcome, createdAt, ranAt, cancellationRequestedAt, finishedAt }` | `TaskState` | `queries/tasks/task.rs` |
| `TaskStatus` enum: `QUEUED`, `RUNNING`, `FINISHED` | `TaskStatus` | `scalars/task_status.rs` |
| `TaskID` scalar | `TaskID` | `scalars/task_id.rs` |
| `TaskOutcome` union: `TaskOutcomeSuccess`, `TaskOutcomeFailed { reason }`, `TaskOutcomeCancelled` | `TaskOutcome` | Success carries no result data here; results are shown through the flow description |
| `TaskFailureReason` union | `TaskError` | see below |

`TaskFailureReason::from_task_error` (`queries/tasks/task_outcome.rs`) dispatches on
`TaskError::error_type`:

| `error_type` | GraphQL variant |
| --- | --- |
| `UpdateDatasetError` → `InputDatasetCompacted` | `TaskFailureReasonInputDatasetCompacted { inputDataset: Dataset, message }` — resolves the input dataset and its owner |
| `WebhookDeliveryError` | `TaskFailureReasonWebhookDeliveryProblem { targetUrl, message }` — timeout, connection failure, or the HTTP status and reason |
| `Empty`, `DatasetCommitError`, `ResetDatasetError` | `TaskFailureReasonGeneral { message, recoverable }`, with a fixed message per variant |
| anything else | `TaskFailureReasonGeneral { message: "Unexpected task error type", recoverable }`, logged as an error |

`TaskOutcomeSuccess` itself carries no result data. Typed results are decoded by the flow
description, each into its own GraphQL type:

| Task result | GraphQL result | Used by flow descriptions |
| --- | --- | --- |
| `TaskResultDatasetUpdate` | `FlowDescriptionUpdateResult`: `Success { numBlocks, numRecords, updatedWatermark, hasMore }`, `UpToDate` | polling ingest, push ingest, transform |
| `TaskResultDatasetHardCompact` | `FlowDescriptionDatasetReorganizationResult` | hard compaction |
| `TaskResultDatasetResetToMetadata` | `FlowDescriptionDatasetReorganizationResult` | reset to metadata |
| `TaskResultDatasetReset` | `FlowDescriptionResetResult` | reset |

Each decoder returns nothing for result types it does not own. The update and reset decoders also
return nothing for the empty result, while the reorganization decoder renders it as `NothingToDo`.

### Things to know

- **A new typed error needs a GraphQL mapping.** Without a branch in `from_task_error` it shows as
  "Unexpected task error type".
- **`InputDatasetCompacted` resolves a live dataset.** If the input dataset was deleted since, the
  handle lookup fails and the whole `outcome` field errors.
- **The `Task` type is not access-checked by itself.** It inherits the authorization of the flow it
  is reached through.

Tests: `src/adapter/graphql/tests/tests/flows/test_gql_dataset_flow_runs.rs` covers task status
changes and failure reasons in flow histories, with the harness in
`src/adapter/graphql/tests/utils/base_gql_flow_runs_harness.rs`.

---

## 12. Recipe: a new task type

1. **Logical plan** — in the adapter crate for the area, `logical_plan_struct!` with only IDs and
   options. Pick a `TYPE_ID` you will never rename. Name the dataset field `dataset_id` if there is
   one, so the store indexes it.
2. **Definition** — `task_definition_struct!` with the resolved inputs the runner needs, and a
   `dev.kamu.tasks.<area>.<action>` task type.
3. **Result and errors** — `task_result_struct!` or `task_result_enum!` if the flow needs data
   back; `task_error_enum!` for failures a flow or UI must tell apart, choosing `recoverable`
   deliberately. Otherwise use the empty variants.
4. **Planner** — a dill component implementing `TaskDefinitionPlanner` with
   `TaskDefinitionPlannerMeta`. Open your own transaction if you read the database, and detach
   anything you carry out of it. When the task cannot run, return
   `PrepareTaskDefinitionError::Failed` with an error marked recoverable or not; `Internal` always
   fails recoverably.
5. **Runner** — a dill component implementing `TaskRunner` with `TaskRunnerMeta`. Keep the long
   work outside transactions, make the final state change atomic and conditional, and map every
   domain error explicitly to recoverable or unrecoverable. Expect to be re-run after a crash.
6. **Register** both in the adapter's `register_dependencies`.
7. **Flow controller** — the code that builds the plan and interprets the result lives in the
   flow-system adapters (`src/adapter/flow-*`).
8. **GraphQL** — map any typed error in `TaskFailureReason::from_task_error`, and any result the
   UI should show in the flow description ([§11](#11-graphql-api)).
9. **Tests** — planner/runner tests in the adapter; agent-level behaviour can be scripted with the
   probe task.

---

## 13. Testing & gotchas

**Tests.**

| What | Where |
| --- | --- |
| Aggregate transitions | `src/domain/task-system/services/tests/tests/test_task_aggregate.rs` |
| Scheduler (create, take, cancel) | `.../tests/test_task_scheduler_impl.rs` |
| Agent loop, recovery, progress messages | `.../tests/test_task_agent_impl.rs` |
| Store contract on every backend | `src/infra/task-system/repo-tests` |

**Gotchas.**

- **A missing planner or runner fails the task.** `get_task_planner_for` / `get_task_runner_for`
  return an `InternalError`, which is logged and finishes the task as an empty recoverable
  failure, so the cause is visible only in the logs. Register planners and runners in every binary
  that runs the agent.
- **Storage errors end the agent's run.** There is no retry around `take_task` or
  `finish_task`; the host restarts the agent after a backoff
  ([background-agents.md](background-agents.md#3-supervision)), and the new run requeues the task
  left `Running`.
- **Cancelling a running task does not stop it.** It only guarantees the run is not retried after
  a restart.
- **An internal planner error loses its cause.** `PrepareTaskDefinitionError::Internal` is logged
  and turned into an empty recoverable error, so the flow retries even when the cause is permanent.
  A planner that knows the task cannot run returns `Failed` with the right recoverability instead.
- **Changing a persisted type is a migration.** Logical plans, results and errors are replayed
  from `task_events` forever; add fields with `#[serde(default)]` and never rename type IDs.

---

## 14. Task queue

A second queue, `task_queue`, holds tasks for workers that run one task kind each. It is separate
from the aggregate above: it knows a task only by its ID, its kind and an optional concurrency
key, never its plan, status or history. Its rows are plain state, not events: an entry lives from
enqueue until its task completes or is removed, and its **claim** (`claim_token`, `worker_id`,
`claimed_at`) says which worker runs it now. The trait is `TaskQueueRepository`; every method
changes at most one entry, in the caller's transaction.

| Operation | Rule |
| --- | --- |
| `enqueue` | Adds an entry with the next `sequence`; a task is queued at most once (`AlreadyQueued`, which leaves the transaction usable) |
| `claim(kind, worker, now, skipped_sequences)` | Sets a fresh claim on the best candidate of the kind, below, other than the skipped entries; `None` when there is none. A skipped entry still holds back the later entries of its key |
| `verify_claim(token)` | Whether the claim is held; holds the entry's row lock until the transaction ends, so a fenced write cannot outlive its claim |
| `requeue(token, count_attempt)` | Clears the claim; the entry is claimable again at once, keeping its `sequence`. `count_attempt` adds to `reschedule_attempts` |
| `list_claimed(kind)` | Claimed entries of a kind, oldest first |
| `complete(token)` | Deletes a claimed entry |
| `remove(task_id)` | Deletes an unclaimed entry; `Claimed` if a worker holds it, `NotQueued` if it is gone |
| `stats` | Per kind: queued and claimed entries, the oldest queued `enqueued_at` |

A stale token fails `requeue` and `complete` with `ClaimNotHeld`, and `verify_claim` returns
`false`.

### Order

- **Across keys:** highest `priority` first, then lowest `sequence`.
- **One claim per concurrency key:** a partial unique index on `concurrency_key` over claimed
  entries.
- **Head of line:** an entry is a candidate only if no entry of its key is claimed and none older
  is waiting, whatever their kinds. Within a key, enqueue order beats priority.
- **No key:** the entry is independent of every other entry.

A unique index alone would not give order: workers of two kinds could pick successive entries of
one key. Head of line offers only the oldest; the index stays as the backstop for entries whose
sequence order differs from their commit order.

### Claims without locks

`claim` reads the best candidate without a lock, then sets the claim with
`UPDATE … WHERE task_id = $1 AND claim_token IS NULL`. Zero updated rows, or a unique violation
on the key, is `ClaimTaskError::LostRace`. So is, on SQLite, a write that another process committed
since the transaction began reading (`SQLITE_BUSY_SNAPSHOT`), or is still making past the busy timeout
(`SQLITE_BUSY`). In Postgres a unique violation aborts the transaction, so the caller ends it and
tries again in a fresh one.

`verify_claim` is an `UPDATE` assigning the token its own value: Postgres re-checks the `WHERE` of a
waiting writer, so a requeue racing a verification either waits for it or makes it fail.

### Wakeups

Each kind has its own channel, `task_queue_<kind>` (`TaskKind::queue_wakeup_channel`), which
`TaskWorkerWakeupSource` listens on. A change signals every kind that may now have a candidate:

| Change | Signals |
| --- | --- |
| Insert | the entry's kind |
| Claim cleared (`requeue`) | the entry's kind, and every kind with an entry left on its key |
| Delete (`complete`, `remove`) | every kind with an entry left on the deleted entry's key; nothing for an entry without a key |
| Claim set | nothing |

Signalling only the next head's kind would miss a kind: two transactions deleting entries of one
key each see the other's entry as the next head, and an older entry committed after a younger one
was claimed becomes claimable when the younger one's claim clears. An extra signal costs one
claim query that finds nothing.

**Known limit.** A signal can still be missed when an enqueue overlaps the completion of an entry
of the same key: the completion's trigger runs before the new entry commits, so it does not see
its kind, and if the enqueue commits first, its kind's worker wakes, still sees the old claim and
sleeps again. That worker claims the entry at its fallback timeout. Closing the gap would take a
signal to every kind on each completion, or row locks.

Postgres notifies from row triggers; SQLite triggers bump a per-kind counter in
`task_queue_wakeups`, which the polling hub reads; the in-memory repository signals as it writes.
Details in [wakeup-listeners.md](wakeup-listeners.md#3-inventory).

### Storage

| Backend | Specifics |
| --- | --- |
| Postgres | `sequence` is an identity column; `task_id` the primary key |
| SQLite | `sequence` is the `AUTOINCREMENT` primary key, so it never repeats; `task_id` is unique |
| In-memory | `InMemoryTaskQueueState` over `InMemoryTransactionalMap`, with the claimed keys as a map of their own standing in for the unique index; claims, `verify_claim` and removals conflict at commit, as row locks order them in Postgres |

The shared suite in `task_queue_repository_test_suite.rs` runs on every backend; its races run
on Postgres and in memory, since SQLite serialises writers. `test_wakeups_per_kind` checks the
signals on every backend.

### Rejected approaches

| Approach | Why |
| --- | --- |
| Row locks (`FOR UPDATE SKIP LOCKED`) to pick the next entry | Not used in this system: a compare-and-set and the unique index decide ([kamu-sqlx-database-work](../../.claude/skills/kamu-sqlx-database-work/SKILL.md#rejected-approaches)) |
| A not-before time and backoff on entries | An entry is there to run as soon as possible; a head waiting for its delay would hold back its whole key. Delayed retries belong to whoever enqueues |
| One wakeup channel for every kind | Every change would wake every kind's workers for a claim query that finds nothing |

---

## 15. Worker runtime

A **task worker** runs the queue entries of one kind (`TaskWorker`, with the kind and its agent's
name as associated constants). Each worker gets an agent of its own, the generic
`TaskWorkerAgent<W>`, registered once per worker as a `BackgroundAgent`
([background-agents.md](background-agents.md)), so the agent host restarts a failing kind alone.
The runtime knows nothing of what a task is: it only claims, and every other change to a claimed
entry belongs to the integration, a `TaskClaimLifecycle` resolved from a transaction the runtime
opens for each call. The hooks over the `Task` resource are in [§18](#18-running-a-task).

| Moment | Runtime | Lifecycle hook |
| --- | --- | --- |
| A claim | `claim` in a fresh transaction, then the hook in the same one | `on_claim`: `Accept` commits; `Refuse` rolls back |
| `execute` returns `Finished` | nothing: the worker ended the claim itself | — |
| `execute` returns `Cancelled` | after a shutdown, with the claim still held | `on_shutdown` |
| `execute` returns an error | an answer, not a crash | `on_error` |
| `execute` panics | caught in the execution's task | `on_panic` |
| The agent starts | every claim of the kind, once the previous run's executions have ended | `on_abandoned` |

**The loop.** While a slot is free (`backgroundAgents.taskWorkers.concurrency`, overridden per kind
by `concurrencyByKind`), the agent claims, and starts each accepted entry in a task of its own. An
entry that is refused, lost to another claimer or failed by `on_claim` goes on a skip list, which
the next wakeup clears, so that the agent moves on to other candidates without retrying it in a
loop. A shutdown stops the claiming before the next claim. Then the agent waits for whichever comes
first:

- an execution ending, whose hook it calls;
- a queue wakeup of its kind ([§14](#wakeups)), or the fallback timeout;
- a shutdown.

One wakeup wait lasts across the executions ending meanwhile, so that frequent completions neither
push its timeout back nor drop a signal. It is served before them, so that completions always ready
cannot starve it. It runs with every slot busy too, keeping the heartbeat and the queue metrics going.

**Executions end with their run.** The executions' tasks outlive one run of the agent. When a run
ends early, by an error, a panic or the host's abort after the shutdown bound, they are cancelled
and aborted with it, and the next run waits until they have ended before it hands the claims of
its kind to `on_abandoned`. One process runs every worker, so no claim belongs to an execution
elsewhere, and no lease or reaper is needed. A graceful shutdown cancels the executions instead and
waits for them, calling their hooks. The runtime waits only for an execution's own future, so a
worker must not use `spawn_blocking` or detach any other work: such work outlives an abort of the
future awaiting it and would run next to the attempt that replaces it.

**Interrupted hooks.** A hook whose task another writer changed meanwhile returns `Interrupted`. Its
transaction is rolled back, and the runtime claims again or calls the hook again at once, the latter
up to 10 times.

**Failures of the runtime.** A failed claim transaction, or a failed read of the queue's statistics,
leaves no claim behind: the agent logs it, counts it (`task_worker_loop_errors_total`) and tries
again at its next wakeup, keeping its executions. After an error of `on_claim` it goes on with the
other entries, so one that can never be claimed does not stop its kind. An
internal error of any other hook leaves its entry claimed, so it ends the run: the host restarts the
agent, and the restart's abandoned pass recovers the claims the run left, its healthy executions'
included, at the cost of a reschedule attempt each.

| Detail | Rule |
| --- | --- |
| Served kinds | `TaskWorkerRegistry`: one kind per registered worker, read by admission. Every process registers the workers, a CLI command included, though only the API server hosts their agents, so both admit the same kinds. Two workers of one kind are a misconfiguration |
| `worker_id` | `{process}/{kind}/{slot}`, `process` generated once per process; a label, never compared |
| Metrics | [metrics.md](metrics.md#task-workers) |

### Rejected approaches

| Approach | Why |
| --- | --- |
| Pausing the kind after a refused claim until the next wakeup | Every other entry of the kind would wait for the fallback timeout, as a refused entry's removal does not always signal its kind |
| Logging a hook's failure and running on | The entry stays claimed and holds back its key until the process restarts |
| Ending the run on any failure of the loop | A database blip would abort every healthy execution and charge each a reschedule attempt, though a failed claim or read leaves nothing to recover |
| A supervisor of the workers' own | The agent host already restarts agents with backoff and isolates panics |

---

## 16. Task resource

A task is also an ordinary resource of type `Task` (`TaskResource`, schema
`https://opendatafabric.org/schemas/tasks/v1alpha1/Task`), following RFC-019 and ODF's Tasks and Flows
spec: an immutable spec holds the intent, and status conditions hold everything learned while
executing it. Its lifecycle controller ([§17](#17-task-controller)) admits, rejects, cancels and finalizes tasks. The type
and its controller are registered in every process (`register_dependencies`), because a
CLI command applies tasks too.

**Spec.** `kind` is one of ODF's kinds, or a Kamu kind named by its schema URI
(`https://kamu.dev/schemas/tasks/v1alpha1/<Kind>`: `PollingIngest`, `ResetToMetadata`,
`WebhookDelivery`, `Probe`). Both sit beside the other fields, with no nesting level. Every kind takes
ODF's common fields (`name`, `serviceAccount`, `onNoOp`, `onFailure`).

Three Kamu kinds sit next to ODF kinds of similar names. Each covers what this node cannot yet express
with ODF's, and the differences go away as more of the system becomes resources:

| Kamu kind | ODF kind | Difference | Until |
| --- | --- | --- | --- |
| `PollingIngest` | `Ingest` | The same operation; reads the polling source from the dataset's metadata, where `Ingest` names a `Source` resource | Datasets and sources become resources, then `Ingest` replaces it |
| `ResetToMetadata` | `Reset` | A different operation: drops the data blocks and keeps all metadata; `Reset` moves a reference back and drops everything after it | Stays a Kamu kind |
| `WebhookDelivery` | `WebhookCall` | Delivers a dataset event to a subscription, in order; `WebhookCall` sends a payload to a `WebhookEndpoint` as a flow step | Flows and webhooks move to resources |

| Form | Type | Target | Where |
| --- | --- | --- | --- |
| Manifest | `TaskManifestSpec` | `DatasetRef`: struct or the `Dataset:account/name` short form | What `apply` reads |
| Stored | `TaskResourceSpec` | `DatasetHandle` | Events, `get`, workers |

`TaskResourceSpecInput` holds either form: a manifest before apply, the stored form after. Reading
JSON tries the stored form first. The projection (`ResourceSpecFromInput::try_from_input`) accepts
only a spec that apply would store: in the stored form, canonical (the target set where the kind has
one, and nothing left for canonicalization to change) and valid.

**Apply** (`TaskSpecPreApply`) canonicalizes the spec once, before anything is stored:

- It resolves the target through `DatasetEntryService::resolve_dataset_handle`, in the account the
  task is applied in. A reference with an ID or DID picks the dataset by that alone, since its name
  and account go stale on a rename; while it picks the stored target, the stored target is kept, so
  a re-apply stays identical.
- It runs before the operation guard, so it answers a dataset the applying principal cannot read
  with the same `ReferencedObjectMissing` as a missing one (`TaskTargetAccess`, shared with the
  guard).
- It requires `target` for every kind that has one, since no flow run supplies it.
- It refuses `serviceAccount` until service accounts exist.
- It refuses the kinds whose other references the node cannot resolve yet: `Ingest` (`Source`),
  `SyncFrom` and `SyncTo` (secret references), and `WebhookCall` (`WebhookEndpoint`).
- It fills every declared default, and caps a `Probe`'s `duration` at a day: values near the limit
  of the duration format do not read back once written. It also caps a `Probe`'s `concurrencyKey` at
  256 characters, since the queue indexes the key and an index entry has a size limit.

The spec is immutable: a changed spec is rejected in plan and apply, and an identical one is a no-op.

**Conditions.** All are scoped to the `Task` type, with these size limits:

| Condition | Owner | Writers | Carried | Limit |
| --- | --- | --- | --- | --- |
| `TaskStatus` | ODF | Apply (`Pending`), the controller, workers | yes | 1 KiB |
| `TaskOutcome` | ODF | Workers; the controller for rejection and cancellation | yes | 16 KiB |
| `TaskPlan` | ODF | Workers | no | 64 KiB |
| `TaskTiming` | Kamu | Whoever writes a `TaskStatus` transition, in the same patch | yes | 1 KiB |
| `TaskExecutionIdentity` | Kamu | The controller at admission | yes | 4 KiB |

`TaskStatusRules` checks every condition patch:

- `TaskStatus` is present and moves only `Pending → Queued | Finished`, `Queued → Running | Finished`
  and `Running → Queued | Finished`.
- `TaskOutcome` exists exactly when the status is `Finished`.
- `TaskOutcome`, `TaskExecutionIdentity` and each `TaskTiming` field never change once set.
- `queuedAt`, `startedAt` and `finishedAt` are written by the first transition into `Queued`,
  `Running` and `Finished`, which must write them, and by no other patch.
- `cancellationRequestedAt` is written only by the transition into `Finished`, whose writer sees
  whether deletion was requested before the task finished.

Error payloads of a failed outcome (`UnsupportedTaskKind`, `ExecutionAttemptsExhausted`,
`InternalError`) implement `TaskErrorPayload`, which writes them as an ODF `TaskError` with a short
`kind`.

**Access** (`TaskResourceOperationGuard`, `TaskResourcePlacement`). A task lands in the account that
owns its target, and an explicit account that differs is rejected. Administrators and the node pass
every check.

| Operation | Allowed to |
| --- | --- |
| Create, update | Administrators only, until execution identity is enforced |
| Read | The account itself, and anyone who reads the target |
| Delete (cancel) | The account itself, and anyone who maintains the target |
| List another account | Administrators; with `--target`, anyone who reads all the given datasets |

A principal who cannot read the target does not see the task at all. A task without a target is
visible to its own account only.

**Commands and API.** Tasks have no commands or GraphQL operations of their own; the generic
[resource commands](resources-framework.md#12-cli) and queries cover them:

| To | Use |
| --- | --- |
| Create one | `kamu apply` with a manifest without a name, which gets a [generated one](resources-framework.md#generated-names) each time |
| List those of some datasets | `kamu list tasks --target <alias, DID or pattern>`, repeatable, finished ones with `--include-deleted` |
| See how one went | `kamu list tasks -w` in one row, `kamu get tasks/<name or ID>` in full |
| Follow them as they run | `kamu list tasks --watch`, or `kamu get tasks/<name or ID> --watch` until it has finished |
| Cancel one | `kamu delete tasks/<name or ID>`, with `--wait` until it has stopped |

- `TaskListColumns` defines the columns of a listing: kind, target, status, outcome, creation and
  finish times, and with `-w` the start time and the error on one line. A task whose conditions do
  not decode leaves those cells empty and logs a warning.
- The task's target is its [target dataset](resources-framework.md#target-dataset) in the framework,
  which makes `--target` work and puts the search in the accounts of the datasets' owners.
- A task in another account is found by its ID, not by its name.

**Schemas.** The documents are in `src/domain/task-system/schemas/tasks/v1alpha1/`. Each Kamu kind
has a stored and an input schema. Both inherit the common fields from ODF's kind definitions and
add only their own fields. Kamu's `TaskSpec`, `TaskSpecInput` and `Task` add the Kamu kinds to
ODF's, and every spec valid against ODF's schema stays valid against Kamu's. RFC-019 names a custom
kind by its schema URI, but ODF's `TaskSpecInput` lists only ODF's kinds, so a manifest of a Kamu
kind validates against Kamu's `Task.json`, not the ODF schema its `$schema` names. Tests keep each
document in step with its Rust type.

---

## 17. Task controller

`TaskController` is the main lifecycle controller of `Task`: an outbox consumer of resource lifecycle
messages (`TransactionalSelfManaged`, starting at the newest message) and a startup job that runs
`UnsettledResourcesScan` over the type. Workers write task status too, so it is not a
`SimpleResourceController`.

**Messages.** It processes the tasks named by `Applied`, `DeletionRequested` and a `StatusUpdated`
that sets `TaskStatus` to `Finished`, read from the carried condition. It ignores every other status
update: a recorded rejection changes the status, so reacting to its own echo would repeat it. Its own
`Finished` writes do come back. After a cancellation, which completes the deletion in the same
transaction, they find the task deleted. A rejection writes `Finished` before its deletion request,
so that echo is the message that completes the deletion, and the later `DeletionRequested` finds the
task deleted. Each step reads the task
anew; a step another writer interrupts is redone (`ResourceControllerStep`, shared with the simple
controller).

**Admission** of a `Pending` task, in two transactions:

1. Begin the reconciliation, committed first: a restart resumes from it, since the startup scan finds
   the task not reconciled.
2. Decide and record, in one transaction:
   - **Admit**, when a worker serves the kind (`TaskWorkerRegistry`): the queue entry (kind and
     concurrency key from the spec), `TaskStatus: Queued` with `queuedAt` and `TaskExecutionIdentity`,
     then `Ready`. The identity is the creator's principal from `CreationProvenance`, or the node for
     an internal producer. The queue's own wakeup reaches the workers.
   - **Reject** otherwise: a `ReconciliationError`, then `Finished` with an unrecoverable `Failed`
     outcome whose `error` is `UnsupportedTaskKind`, then a deletion request. The outcome is the
     lasting record: completing the deletion removes the `ReconciliationError`.

A task past `Pending` that needs reconciliation again, such as after a label edit, only gets its
generation recorded as reconciled.

Admission checks no permissions and does not look the target up again. Apply checks the caller. A
worker of a dataset kind runs its [operation job](dataset-operations.md#5-who-runs-it) as the
execution identity, and the job checks the permission the operation needs, so a change in between is
seen there. Admission runs right after apply, so a check there would catch nothing these two miss.

**Cancellation and finalization** of a task whose deletion was requested:

| `TaskStatus` | Step |
| --- | --- |
| `Pending` | One transaction: `Finished` with `Cancelled` and `cancellationRequestedAt`, then complete the deletion |
| `Queued` | One transaction: remove the queue entry, record the same, then complete the deletion |
| `Running` | Wait: the worker records its outcome, whose status update brings the task back |
| `Finished` | Complete the deletion |

A queue change and the status change that records it are made together by `TaskQueueTransitions`, in
the caller's transaction: enqueue with `Queued`, and removal with `Cancelled`, next to the changes
of a claimed entry ([§18](#18-running-a-task)). An entry already queued, or claimed meanwhile,
interrupts the step, which is redone on the current state.

---

## 18. Running a task

`TaskClaimLifecycleImpl` implements the runtime's hooks ([§15](#15-worker-runtime)) over the `Task`
resource, and a worker sees its task through `ClaimedTask`. Both change the queue entry and the task
through `TaskQueueTransitions`, in one transaction.

**Hooks:**

| Hook | Effect | When deletion was requested |
| --- | --- | --- |
| `on_claim` | `Running`, with `startedAt` at the first start | Refused; the controller cancels the task |
| `on_error` | `Finished` with a recoverable `Failed`, whose `error` is `InternalError`. The details are only logged | The same: the task did fail |
| `on_panic`, `on_abandoned` | Back to `Queued`, counting a reschedule attempt. Once `backgroundAgents.taskWorkers.maxRescheduleAttempts` were counted, `Finished` with a recoverable `Failed`, whose `error` is `ExecutionAttemptsExhausted`. A panic's message is only logged | `Finished` with `Cancelled` |
| `on_shutdown` | Back to `Queued`, not counted | `Finished` with `Cancelled` |

A task requeued keeps its place. Nothing here waits before a retry: that is left to whoever
scheduled the task. A hook finding the claim gone changes nothing, since a worker may finish its
task and then panic: what it recorded stands.

**`ClaimedTask`**, each write in a transaction of its own:

| Method | Use |
| --- | --- |
| `save_conditions` | Records a plan or progress. Its result says whether cancellation was requested |
| `finish` | The worker's own changes, the outcome, the end of the claim and the deletion request, all in one transaction. `OnCancellation` says what a cancellation requested by then does: `Cancel` ends the task as cancelled without the worker's changes, `Finish` is for work that can no longer be taken back. The periodic check alone would leave a gap before the finish |
| `cancel` | `finish` with `Cancelled` |
| `cancellation_requested` | A future to race against long work; it reads the task every 5 seconds |
| `attempt_id` | The identity an attempt stages its output under, so that a retry never uses what an abandoned attempt left |

**Two guards protect every write:**

- The **claim token** stops an execution that lost its claim: the write fails with `ClaimLost`, and the
  worker stops at once. The check locks the entry until the transaction ends.
- The **status generation** detects a writer racing this transaction, such as a deletion request. The
  transaction is rolled back and redone, up to 10 times, so the changes a worker passes to `finish`
  may run more than once, and must be confined to the transaction.

**Lock order.** A transaction changes a queue entry that others can see before its task. A claim can
only lock them in that order, and the opposite one deadlocks with it on Postgres.

**Cancelling a running task** is its deletion. The worker notices it at a write or through
`cancellation_requested`, and calls `cancel`, or finishes normally when its changes can no longer be
taken back. Either way the controller then completes the deletion ([§17](#17-task-controller)).

**Adding a worker:**

1. Implement `TaskWorker` with the kind's queue name (`TaskResourceSpec::task_kind`). Load the
   `ClaimedTask` first, race long work against the shutdown token and `cancellation_requested`, and end
   with `finish` or `cancel`. `ProbeTaskWorker` is the smallest example.
2. Return `Finished` after ending the claim or on `ClaimLost`, and `Cancelled` on a shutdown.
3. Add the worker and its `TaskWorkerAgent` to `register_worker_dependencies`. Admission then accepts
   the kind, in CLI commands too.

`Probe` is the only kind with a worker.

### Rejected approaches

| Approach | Why |
| --- | --- |
| Noticing cancellation only at the worker's next write | A long engine run or fetch writes nothing for a long time, and would run to its end |
| Failing a hook, or a worker's write, on a concurrent change of the task | An edited label would end the agent's run and charge every healthy execution a reschedule attempt |
| Delaying a requeue after a crash | The queue holds only work that may run at once; a delayed retry belongs to the flow |

---

## 19. File/crate reference map

| Concern | Path |
| --- | --- |
| Aggregate | `src/domain/task-system/domain/src/aggregates/task.rs` |
| Events, state projection, status, ID, metadata | `src/domain/task-system/domain/src/entities/task/` |
| Logical plan envelope and macro | `src/domain/task-system/domain/src/entities/logical_plan/` |
| Task definition envelope and macro | `src/domain/task-system/domain/src/entities/task_definition/` |
| Outcome, result, error and their macros | `src/domain/task-system/domain/src/entities/task_outcome/` |
| `TaskProgressMessage`, producer name | `src/domain/task-system/domain/src/messages/` |
| `TaskEventStore`, `TaskQueueWakeupSource`, `TaskQueueRepository`, `TaskWorkerWakeupSource` | `src/domain/task-system/domain/src/repos/` |
| Task queue entry and its row | `src/domain/task-system/domain/src/entities/task_queue/` |
| Task queue values (`TaskKind`, `ConcurrencyKey`, `ClaimToken`, …) | `src/domain/task-system/domain/src/values/` |
| `TaskScheduler`, `TaskAgent`, `TaskDefinitionPlanner`, `TaskRunner` | `src/domain/task-system/domain/src/services/` |
| `TaskWorker`, `TaskWorkerDescriptor`, `TaskClaimLifecycle`, `TaskExecutionEnd`, `TaskWorkersConfig` | `src/domain/task-system/domain/src/workers/` |
| Scheduler, agent, metrics, probe planner and runner | `src/domain/task-system/services/src/` |
| `TaskWorkerAgent`, its executions and metrics, `TaskWorkerRegistry`, `ProbeTaskWorker` | `src/domain/task-system/services/src/workers/` |
| Worker runtime tests, scripted worker and lifecycle | `src/domain/task-system/services/tests/tests/test_task_worker_agent.rs`, `tests/tests/utils/` |
| Store and wakeup source per backend | `src/infra/task-system/{inmem,postgres,sqlite}/src/` |
| Store and queue test suites | `src/infra/task-system/repo-tests/src/` |
| Schema | `migrations/{postgres,sqlite}/*_persistent_tasks.sql`, `*_last_stored_event_id.sql`, `*_task_queue.sql`, `migrations/postgres/*_tasks_listen_notify.sql` |
| Dataset task types | `src/adapter/task-dataset/src/` |
| Webhook task type | `src/adapter/task-webhook/src/` |
| Flow side: scheduling, progress consumer, abort | `src/domain/flow-system/services/src/flow/flow_agent_impl.rs`, `flow_abort_helper.rs` |
| Flow controllers building plans | `src/adapter/flow-dataset/src/flow_controllers/`, `src/adapter/flow-webhook/src/flow_controllers/` |
| GraphQL task types, failure reasons | `src/adapter/graphql/src/queries/tasks/`, `src/adapter/graphql/src/scalars/task_{id,status}.rs` |
| `Task` resource: spec forms, conditions, payloads, status rules | `src/domain/task-system/domain/src/resources/task/` |
| `Task` pre-apply, placement, guard, condition schemas, controller, queue transitions, claim hooks, `ClaimedTask` | `src/domain/task-system/services/src/resources/task/` |
| `Task` schema documents | `src/domain/task-system/schemas/tasks/v1alpha1/` |
| `Task` test harness and tests | `src/domain/task-system/services/src/testing/`, `services/tests/tests/resources/` |
| App wiring | `src/app/cli/src/app.rs`, `src/app/cli/src/database.rs` |
