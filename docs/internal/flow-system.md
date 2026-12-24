# Flow System — Architecture

> **Status:** in production; decides when work runs, and hands each run to the
> [task system](task-system.md). Behaviour that surprises newcomers is listed in
> [§15](#15-gotchas).
> Type names and paths below are drawn from source — when they drift, treat the source as canonical
> and update this page.

---

## Agent / newcomer quick-start

**One-paragraph mental model.** A **flow binding** names a recurring job: a flow type
(`dev.kamu.flow.dataset.ingest`, `…transform`, `…compact`, `dev.kamu.flow.webhook.deliver`, …) and a
**scope** (a dataset, a webhook subscription, the system). Per binding, users store a **trigger**
(a schedule or a reactive rule, plus a stop policy) and optionally a **configuration** (type-specific
options and a retry policy). A **flow** is one run of a binding — an event-sourced aggregate that
collects **activation causes** (manual, schedule, upstream data change, next ingest iteration), waits
on a **start condition** (schedule, throttling, batching), and when due is **activated** by the
**flow agent**: a **flow controller** for its type builds a task logical plan and the task system
runs it. When the task finishes, the flow agent records the outcome, retries if the failure is
recoverable and the retry policy allows, and on success lets the controller **propagate** it —
typically to **sensors** that start flows of downstream datasets or webhook deliveries. A second
background agent replays all flow, trigger and configuration events into a per-binding **flow
process state** (healthy, failing, paused, auto-stopped); that projector also auto-stops triggers
after too many failures and schedules the next periodic run. The same agent records **activation
links** from each upstream flow to the downstream flows it started.

**Where to start reading, by intent:**

| You want to… | Start at |
| --- | --- |
| Learn the vocabulary | [§2 Concepts](#2-concepts) |
| Follow one flow from trigger to completion | [§5 Life of a flow](#5-life-of-a-flow) |
| Understand when a flow is scheduled | [§6 Scheduling](#6-scheduling) |
| See how datasets react to each other | [§8 Sensors and propagation](#8-sensors-and-propagation) |
| Understand health, failures and auto-stop | [§9 Flow process state](#9-flow-process-state) |
| See what each flow type does | [§10 Flow types](#10-flow-types) |
| Read or drive flows through GraphQL | [§12 GraphQL API](#12-graphql-api) |
| Add a flow type | [§14 Recipe](#14-recipe-a-new-flow-type) |
| Know what can go wrong | [§15 Gotchas](#15-gotchas) |
| Find the file for X | [§16 Reference map](#16-filecrate-reference-map) |

---

## Table of contents

- [Flow System — Architecture](#flow-system--architecture)
  - [Agent / newcomer quick-start](#agent--newcomer-quick-start)
  - [Table of contents](#table-of-contents)
  - [1. Purpose \& scope](#1-purpose--scope)
  - [2. Concepts](#2-concepts)
  - [3. Layers and crates](#3-layers-and-crates)
  - [4. The flow aggregate](#4-the-flow-aggregate)
    - [State](#state)
    - [Events](#events)
    - [Activation causes](#activation-causes)
  - [5. Life of a flow](#5-life-of-a-flow)
  - [6. Scheduling](#6-scheduling)
    - [Throttling](#throttling)
    - [Deciding the activation time](#deciding-the-activation-time)
    - [Reactive batching](#reactive-batching)
  - [7. The flow agent](#7-the-flow-agent)
    - [Startup recovery](#startup-recovery)
    - [Main loop](#main-loop)
    - [Activation](#activation)
    - [Progress of a task](#progress-of-a-task)
    - [Consumed messages](#consumed-messages)
    - [Run, cancel, query](#run-cancel-query)
  - [8. Sensors and propagation](#8-sensors-and-propagation)
    - [Dispatcher](#dispatcher)
    - [Sensors](#sensors)
    - [Propagation](#propagation)
  - [9. Flow process state](#9-flow-process-state)
    - [The event stream and its agent](#the-event-stream-and-its-agent)
    - [State](#state-1)
    - [Projector reactions](#projector-reactions)
    - [Queries](#queries)
    - [Flow activation links](#flow-activation-links)
  - [10. Flow types](#10-flow-types)
    - [Webhook delivery](#webhook-delivery)
  - [11. Scope removal and external events](#11-scope-removal-and-external-events)
    - [Scope removal](#scope-removal)
    - [Changes made outside flows](#changes-made-outside-flows)
  - [12. GraphQL API](#12-graphql-api)
    - [Flow types in the schema](#flow-types-in-the-schema)
    - [Queries](#queries-1)
    - [Mutations](#mutations)
    - [Types](#types)
    - [Things to know](#things-to-know)
  - [13. Storage](#13-storage)
  - [14. Recipe: a new flow type](#14-recipe-a-new-flow-type)
  - [15. Gotchas](#15-gotchas)
    - [Behaviour by design](#behaviour-by-design)
  - [16. File/crate reference map](#16-filecrate-reference-map)

---

## 1. Purpose & scope

The flow system owns **when and why** work happens: schedules, reactions to upstream changes,
manual runs, batching, throttling, retries, and the health of each recurring job. It never touches
datasets or sends HTTP requests itself; that is the [task system](task-system.md)'s job, reached only
through `TaskScheduler::create_task` / `cancel_task` and `TaskProgressMessage`, or, if
configured, by creating [`Task` resources](#activation).

Covered elsewhere:

| Topic | Owner |
| --- | --- |
| Task execution, planners, runners, task outcomes and recoverability | [task-system.md](task-system.md) |
| How the flow agent and the flow-system event agent wake up | [wakeup-listeners.md](wakeup-listeners.md) |
| Outbox delivery, and the `(tx_id, event_id)` ordering the event bridge also uses | [outbox.md](outbox.md#6-ordering--delivery-guarantees) |
| Flow agent, flow completion and projector metrics, alerts | [metrics.md](metrics.md#flow-agent) |

---

## 2. Concepts

| Term | Type | Meaning |
| --- | --- | --- |
| Flow type | `FlowBinding::flow_type: String` | What kind of job, e.g. `dev.kamu.flow.dataset.ingest` |
| Scope | `FlowScope(serde_json::Value)` | What it applies to: JSON with a mandatory `type` — `System`, `Dataset { dataset_id }`, `WebhookSubscription { subscription_id, event_type, dataset_id? }` |
| Binding | `FlowBinding { flow_type, scope }` | The key for triggers, configurations, the pending flow and the process state |
| Trigger | `FlowTrigger` aggregate | *When* to run: `FlowTriggerRule::Schedule` or `::Reactive`, a pause flag and a `FlowTriggerStopPolicy` |
| Configuration | `FlowConfiguration` aggregate | *How* to run: a type-specific `FlowConfigurationRule` and an optional `RetryPolicy` |
| Flow | `Flow` aggregate | One run of a binding, possibly over several task attempts |
| Activation cause | `FlowActivationCause` | Why a flow exists: `Manual`, `AutoPolling`, `ResourceUpdate`, `IterationFinished` |
| Start condition | `FlowStartCondition` | What a waiting flow waits for: `Schedule`, `Throttling`, `Reactive` (batching), `Executor` (its task) |
| Flow controller | `dyn FlowController` + `FlowControllerMeta` | Per-type plug-in: builds the task plan, propagates success, owns sensors |
| Sensor | `dyn FlowSensor` | In-memory listener for one scope, reacting to successes in the scopes it depends on |
| Process state | `FlowProcessState` | Per-binding health projection: effective state, failures, last/next run |
| Activation link | `FlowActivationLink` | An upstream flow whose success activated a downstream flow, which took that activation on |

The scope is opaque to the domain crates; adapters define the scope kinds and query helpers
(`FlowScopeDataset`, `FlowScopeSubscription`).

---

## 3. Layers and crates

```mermaid
flowchart TD
    API["GraphQL / CLI"]

    subgraph DOMAIN["kamu-flow-system (domain)"]
        AGG["Flow, FlowTrigger, FlowConfiguration aggregates<br/>FlowProcessState · FlowSensor"]
        TRAITS["FlowController · FlowSensorDispatcher · event stores<br/>FlowSystemEventBridge · service traits"]
    end

    SVC["kamu-flow-system-services<br/>FlowAgentImpl, scheduling, trigger/config/run/query services,<br/>sensor dispatcher, abort helper, FlowSystemEventAgentImpl,<br/>FlowProcessStateProjector, FlowActivationLinkProjector,<br/>system GC controller"]
    INFRA["kamu-flow-system-{inmem,postgres,sqlite}<br/>event stores, process-state and activation-link<br/>repositories, event bridge, wakeup sources"]
    ADP["kamu-adapter-flow-dataset · kamu-adapter-flow-webhook<br/>controllers, sensors, config rules, scopes, event bridges,<br/>upstream flow extractor"]
    TASKS["task system"]

    API -- "FlowTriggerService, FlowConfigurationService,<br/>FlowRunService, FlowQueryService, FlowProcessStateQuery" --> DOMAIN
    SVC -- implements --> TRAITS
    INFRA -- implements --> TRAITS
    ADP -- "controllers/sensors via dill metadata" --> TRAITS
    SVC -- "create_task / cancel_task,<br/>apply of Task resources" --> TASKS
    TASKS -. "TaskProgressMessage,<br/>StatusUpdated of Task resources (outbox)" .-> SVC
```

| Crate | Path |
| --- | --- |
| `kamu-flow-system` | `src/domain/flow-system/domain` |
| `kamu-flow-system-services` | `src/domain/flow-system/services` |
| `kamu-flow-system-inmem` / `-postgres` / `-sqlite` | `src/infra/flow-system/*` |
| `kamu-flow-system-repo-tests` | `src/infra/flow-system/repo-tests` |
| `kamu-adapter-flow-dataset` | `src/adapter/flow-dataset` |
| `kamu-adapter-flow-webhook` | `src/adapter/flow-webhook` |

Two background agents run in the API server: `FlowAgentImpl` (activations and task progress) and
`FlowSystemEventAgentImpl` (projections), each restarted by its host after a failure. On a
shutdown the flow agent stops while waiting for the next activation, and the event agent between
batches ([background-agents.md](background-agents.md)). Storage backends are chosen in
`src/app/cli/src/database.rs`; agent configuration comes from `flowSystem` and
`backgroundAgents` in the CLI config (`src/app/cli/src/services/config/models.rs`).

---

## 4. The flow aggregate

`Flow` (`domain/src/aggregates/flow/flow.rs`) over `FlowState`
(`domain/src/entities/flow/flow_state.rs`), persisted through `FlowEventStore`.

### State

| Field | Meaning |
| --- | --- |
| `flow_binding` | Fixed at creation |
| `activation_causes` | Causes gathered before the first task was scheduled; the first is the *primary* cause |
| `late_activation_causes` | Causes that arrived after a task was scheduled; they may seed the next flow (see [§5](#5-life-of-a-flow)) |
| `start_condition` | What it waits for now; cleared once its task runs |
| `config_snapshot` | Taken at creation from the stored configuration, or from a forced configuration (a manual run, or the ingest controller carrying the snapshot into the next iteration). Follows configuration changes until the flow has a task, unless the flow is requested on demand (it has a `Manual` or `IterationFinished` cause, the only causes that can come with a forced configuration). A forced configuration merging into this pending flow replaces it only when it moves the activation earlier. The controller reads it when it builds the task |
| `retry_policy` | Taken at creation from the configuration, or the flow type's default (`flowSystem.defaultRetryPolicies`). Follows configuration changes until the flow has a task; a flow already retrying keeps the policy it started with |
| `task_ids` | One per attempt |
| `outcome` | `FlowOutcome::{Success(TaskResult), Failed(TaskError), Aborted}` |
| `timing` | `first_activated_at`, `scheduled_for_activation_at`, `awaiting_executor_since`, `running_since`, `last_attempt_finished_at`, `completed_at` |

Status is derived: `Finished` if there is an outcome, else `Retrying` if a previous attempt
finished, else `Running` if a task runs, else `Waiting`.

```mermaid
stateDiagram-v2
    [*] --> Waiting: Initiated
    Waiting --> Waiting: ActivationCauseAdded, StartConditionUpdated,<br/>ScheduledForActivation, TaskScheduled
    Waiting --> Running: TaskRunning
    Running --> Retrying: TaskFinished(recoverable failure,<br/>next_attempt_at set)
    Retrying --> Running: TaskScheduled, then TaskRunning
    Running --> Finished: TaskFinished(success / final failure) + Completed,<br/>or TaskFinished(cancelled)
    Waiting --> Finished: Aborted
    Retrying --> Finished: Aborted
    Running --> Finished: Aborted
    Finished --> [*]
```

A `Task` resource can finish without having run, for example when it is rejected or cancelled in the
queue. `TaskFinished` then applies to a `Waiting` or `Retrying` flow as it does to a `Running` one.

### Resource ID of a flow

A flow is not stored as a resource, but has a permanent resource ID by which the tasks it owns refer
to it ([owner references](resources-framework.md#owner-references)). `FlowEventStore` assigns it when
the flow is first saved and finds either ID by the other. It is kept only in the `flows` row, not in
the events.

### Events

| Event | Effect |
| --- | --- |
| `Initiated` | Binding, first cause, config snapshot, retry policy |
| `ActivationCauseAdded` | Appends to `activation_causes`, or to `late_activation_causes` once a task exists |
| `StartConditionUpdated` | Sets the start condition; `Executor` also sets `awaiting_executor_since`. Rejected once a task awaits an executor |
| `ScheduledForActivation` | Sets the planned activation time. Rejected once a task awaits an executor |
| `ConfigSnapshotModified` | Replaces the snapshot: a forced configuration merged into a pending flow, or a configuration change before the flow has a task |
| `RetryPolicyModified` | Replaces the retry policy after a configuration change. Rejected once the flow has a task |
| `TaskScheduled` | Appends a task ID; sets `first_activated_at` the first time. Also names the `Task` resource that runs the task, or none for a task of the legacy task system |
| `TaskRunning` | Sets `running_since`, clears the start condition. Recorded once per task |
| `TaskFinished` | Clears the start condition; sets the outcome or a retry (below). Rejected unless a task awaits or has an executor |
| `Completed` | Emitted right after a final non-aborted `TaskFinished`; carries the outcome and the late causes. Also ends a flow whose next task is refused (below) |
| `Aborted` | Outcome `Aborted`; idempotent; rejected after success |

What `TaskFinished` does, by how the task finished:

- success: outcome `Success`;
- cancelled: outcome `Aborted`;
- failure with `next_attempt_at`: back to waiting, with that activation time (`Retrying`);
- failure without it: outcome `Failed`.

`Completed` also ends a flow with a `Failed` outcome while it awaits no task, when the task of its next
attempt is refused (`Flow::fail_before_task`). This clears the planned activation time, and the stores
drop the flow from the due ones.

`Flow::on_task_finished` computes `next_attempt_at` from the retry policy only for
**recoverable** failures, with the attempt number equal to the number of tasks so far — so
`max_attempts = N` allows N retries, N + 1 tasks in all. Aborted flows never get `Completed`.

### Activation causes

| Cause | Raised by | Deduplicated against the flow's causes |
| --- | --- | --- |
| `Manual { initiator_account_id }` | `FlowRunService::run_flow_manually` | one per initiator |
| `AutoPolling` | schedule triggers, restart recovery | one per flow |
| `ResourceUpdate { changes, resource_type, details }` | sensors, external dataset changes | compared on `details` and `changes` |
| `IterationFinished` | ingest with more data to fetch | never |

`ResourceChanges` is `NewData { blocks_added, records_added, new_watermark }` or `Breaking` (history
rewritten: compaction, reset, force push). For datasets, `details` is
`DatasetResourceUpdateDetails`: dataset ID, old and new head, and a `DatasetUpdateSource`
(`UpstreamFlow`, `HttpIngest`, `SmartProtocolPush`, `ExternallyDetectedChange`).

A cause with the `UpstreamFlow` source points back at the flow that produced the change. The
reverse direction, from a flow to the flows it activated, is kept as **activation links**
([§9](#flow-activation-links)). A flow processes only its `activation_causes`, so only those are
linked: a late cause is linked through the flow it moves to on completion, or not at all when it
is dropped.

---

## 5. Life of a flow

```mermaid
sequenceDiagram
    participant SRC as Trigger / manual run /<br/>sensor / ingest iteration
    participant SCH as FlowSchedulingServiceImpl
    participant FA as FlowAgentImpl
    participant C as FlowController
    participant TS as task system
    participant PR as FlowProcessStateProjector

    SRC->>SCH: trigger_flow_common (caller's transaction)
    alt binding has a pending flow
        SCH->>SCH: merge cause, maybe move activation
    else no pending flow
        SCH->>SCH: Flow::new(config snapshot, retry policy)<br/>+ start condition + ScheduledForActivation(t)
    end

    note over FA: wakes at t
    rect rgba(128, 128, 128, 0.12)
        note over FA,TS: one transaction per flow: activate_flows
        FA->>C: build_task_logical_plan(flow)
        FA->>TS: create_task(plan, metadata{flow_id})
        FA->>FA: StartConditionUpdated(Executor) + TaskScheduled
    end

    TS-->>FA: TaskProgressMessage::Running → flow.on_task_running
    TS-->>FA: TaskProgressMessage::Finished → flow.on_task_finished
    alt recoverable failure, retries left
        FA->>FA: Retrying: TaskFinished carries next_attempt_at<br/>(activated again like any due flow)
    else final outcome
        FA->>FA: Completed
        opt success with a non-empty result
            FA->>C: propagate_success → sensors / next iteration
        end
    end

    note over PR: later, via FlowSystemEventAgent
    PR->>PR: on Completed: update process state,<br/>maybe auto-stop or resume the trigger
    opt success, or recoverable failure with the trigger still active
        PR->>SCH: late causes → schedule_late_flow_activations (new flow at once)
    end
    PR->>SCH: active schedule → next auto-polling flow
```

There is **at most one pending (non-finished) flow per binding**; everything that wants the binding
to run while one is pending merges into it. Once its task is scheduled, new causes become *late*
causes. When the flow completes, they start a fresh flow only if it succeeded, or failed recoverably
while its trigger is still active ([§9](#projector-reactions)). After an unrecoverable failure, or a
recoverable one that stopped the trigger, they are dropped; aborted flows never complete, so theirs
are dropped too.

The task-progress consumer runs in its own transaction (`TransactionalWrapped`, initial boundary
`Latest`). A message for a flow that already finished — for example, aborted while its task ran —
is ignored.

---

## 6. Scheduling

All entry points funnel into `FlowSchedulingServiceImpl::trigger_flow_common(trigger_time, binding,
maybe_trigger_rule, causes, maybe_forced_config)`
(`services/src/flow/flow_scheduling_service_impl.rs`). It runs in the caller's transaction.

| Caller | Trigger rule passed | Cause |
| --- | --- | --- |
| Schedule trigger activated (`activate_flow_trigger`) | `Schedule` | `AutoPolling` |
| Periodic continuation after a completion (projector) | `Schedule` | `AutoPolling` |
| Late causes after a completion (projector) | none | the late causes |
| `FlowRunService::run_flow_manually` | none | `Manual` |
| `FlowRunService::run_flow_automatically` (sensors, ingest iteration) | as given, usually `Reactive` | as given |
| Restart recovery of waiting reactive flows | `Reactive` | `AutoPolling` |

### Throttling

A binding may not start more often than `FlowAgentConfig::mandatory_throttling_period` (config
`flowSystem.mandatoryThrottlingPeriodSecs`, default 60 s). The boundary is
`last_attempt_at + period`, where `last_attempt_at` comes from the **process state projection**
([§9](#9-flow-process-state)), floored at the activation time. If the boundary pushes the activation
later, the start condition becomes `Throttling { interval, wake_up_at, shifted_from }`.

Manual runs, trigger messages and startup recovery round their activation time to `awaiting_step`
(`flowSystem.awaitingStepSecs`, default 1 s). Automatic runs round only the event time they are
given; their scheduling time is the first cause's time, which callers pass unrounded. Times computed
from these (schedule ticks, retry delays, batching deadlines, throttling boundaries) are not rounded.

### Deciding the activation time

| Context | New flow | Pending flow |
| --- | --- | --- |
| Schedule | `max(boundary, schedule.next_activation_time(now, last_attempt))`; condition `Schedule` or `Throttling` | with only `AutoPolling` causes and no task: planned as a new flow, so a changed schedule moves it earlier or later. Otherwise moved earlier only if the boundary is before the planned time |
| None (manual, late causes) | `max(boundary, activation_time)` | moved earlier if the boundary is before the planned time, and only then a forced configuration replaces the snapshot |
| Reactive | batching evaluation, below | re-evaluated only if it still waits on a `Reactive` condition. A new input moves it earlier only; a changed rule moves it earlier or later, unless the flow is requested on demand |

A pending flow whose task is queued or running is neither moved nor reconfigured, whatever the context:
it only records the [late cause](#state).

`Schedule::TimeDelta { every }` gives `max(now, last_attempt + every)`, or `now` when the binding
never ran — so a new trigger on a fresh binding runs at once.
`Schedule::Cron` gives the next tick after now (5-field expression, seconds prepended).

### Reactive batching

`evaluate_flow_reactive_rule` sums `records_added` over the flow's `ResourceUpdate` causes, noting
any `Breaking` one. With the rule's `BatchingRule` (`Immediate`, or
`Buffering { min_records_to_await, max_batching_interval }`):

- the batching deadline is the primary cause's time + `max_batching_interval`;
- the start condition is set to `Reactive { active_rule, batching_deadline,
  last_activation_cause_index }` so the UI can show progress;
- if records ≥ minimum, the deadline passed, or a change was breaking, the flow activates now
  (subject to throttling); otherwise it is scheduled for the deadline. At the deadline it runs even
  with fewer records than the minimum;
- a flow with no `ResourceUpdate` cause is not scheduled at all.

Records are counted across all inputs together, not per input.

---

## 7. The flow agent

`FlowAgentImpl` (`services/src/flow/flow_agent_impl.rs`) is a singleton `BackgroundAgent`, outbox
consumer and `InitOnStartup` job.

### Startup recovery

`JOB_KAMU_FLOW_AGENT_RECOVERY`, after the dataset dependency graph is indexed, in one transaction,
at the rounded current time:

1. **Waiting flows** with a `Reactive` start condition are re-evaluated with an `AutoPolling` cause,
   so batching deadlines that passed during downtime fire.
2. **Enabled triggers** — schedule triggers first, so roots update before derived datasets:

   | Pending flow | Schedule | Reactive |
   | --- | --- | --- |
   | none | activated: a flow is enqueued | activated: the sensor is registered with `FlowSensorActivation::CatchUp`, so `on_activated` catches up on missed input |
   | exists | nothing; its completion plans the next one | the sensor is registered with `FlowSensorActivation::Restore`, skipping `on_activated`: the pending flow already holds the input seen before the restart |

   `Restore` relies on startup order: every startup job finishes before any background agent
   starts, so the outbox delivers messages written before or during downtime (task results,
   `DatasetExternallyChangedMessage` from pushes) only once restored sensors exist; a change that
   arrives while the pending flow has a task becomes a late cause. An input change that posts no
   message is invisible to sensors at any time; only a `CatchUp` activation notices it.

Trigger messages arriving before recovery finished are ignored; recovery reads the current state
instead.

### Main loop

```mermaid
flowchart TD
    START(["activate_due_flows<br/>now fixed for the pass"]) --> PAGE["get_flows_due_for_activation(now, after, batch_size)<br/>key-set paging by (time, flow_id)"]
    PAGE --> EACH["activate_flows, one transaction per flow"]
    EACH -- ConcurrentModification --> SKIP["skip, re-read next pass"]
    EACH -- Internal error --> LOG["log, continue"]
    EACH -- ok --> HB
    SKIP --> HB
    LOG --> HB["heartbeat after the page"]
    HB -- "page was full" --> PAGE
    HB -- "last page" --> NEAR["nearest_flow_activation_moment()"]
    NEAR --> WAIT["sleep until nearest<br/>(awaiting_step if already overdue),<br/>or until a wakeup signal"]
    WAIT --> START
```

`batch_size` comes from `backgroundAgents.batching.flowActivations` (default 20). A failed activation
leaves the flow due; it is retried after `awaiting_step`, never in a tight loop. The wakeup channel
fires when a flow's `scheduled_for_activation_at` moves (details in
[wakeup-listeners.md](wakeup-listeners.md)).

### Activation

`activate_flows` → `schedule_flow_task` finds the controller for the flow type, creates the task,
sets the `Executor` start condition and records `TaskScheduled`. A concurrent modification of the flow
rolls back the whole activation, including the task.

`flowSystem.taskSystem` in the CLI config chooses the task system, per task:

| Mode | The controller builds a `Task` resource | It does not |
| --- | --- | --- |
| `Legacy` (default) | Legacy task | Legacy task |
| `New` | `Task` resource | Legacy task |

- **A legacy task** comes from `build_task_logical_plan` and names its flow in the metadata
  `METADATA_TASK_FLOW_ID`.
- **A `Task` resource:**
  - Its spec and account come from `FlowController::build_task_request`. `None` means that the flow runs
    only in the legacy task system; which controllers build one is in [Flow types](#10-flow-types).
  - `FlowTaskService` applies the resource on behalf of the node.
  - Its owner references hold the [flow's resource ID](#resource-id-of-a-flow).
  - The task [runs with the permissions](task-resources.md#whom-a-task-runs-as) of that account, so a
    flow fails once the owner of its dataset loses access to an input.
  - Its numeric task ID comes from the sequence of the legacy tasks, so one history can hold both.
  - A refusal to apply fails the flow for good, with the refusal as an unrecoverable error, since apply
    would refuse the same task again. An example is a secret set that a push names, deleted after the
    trigger.

### Progress of a task

`FlowTaskProgressService` moves the flow on for both task systems: it records the task's event, and when
that completes the flow, calls [`propagate_success`](#propagation) for a success with a non-empty result
and records the completion metrics.
`Flow` itself decides [which progress it ignores](#repeated-and-skipped-states). Each task system has
its own consumer in front:

| | Legacy task | `Task` resource |
| --- | --- | --- |
| Consumer | `FlowAgentImpl` | `FlowTaskMessageConsumer` |
| Message | `TaskProgressMessage` | `ResourceLifecycleMessage::StatusUpdated` that sets `TaskStatus` |
| Finds the flow by | `METADATA_TASK_FLOW_ID` | The `FlowRun` owner reference |
| On a concurrent change of the flow, or of a flow its success is passed on to | Stops at the message | Processes the message again, in a new transaction |

`FlowTaskMessageConsumer` takes the progress from the message and never reads the resource, so a flow
completes even if its task was purged meanwhile. It ignores a task that is not the latest of the flow
(`FlowState::last_task_resource_id`). `FlowController::map_task_outcome` turns the outcome into the one
the flow records, so that flows store the same for both task systems:

| Outcome of the resource | Outcome on the flow, by default | For a `Transform` or `PollingIngest` |
| --- | --- | --- |
| `Success` | `Success` with an empty result | `TaskResultDatasetUpdate::Updated` |
| `NoOp` | `Success` with an empty result | `TaskResultDatasetUpdate::UpToDate` |
| `Failed` with `InputDatasetCompacted`, of a `Transform` | as any failure | `TaskErrorDatasetUpdate::InputDatasetCompacted` |
| `Failed` with `HeadMoved` | as any failure | `TaskErrorDatasetCommit::RefMoved` |
| Any other `Failed` | `Failed` with `TaskError::general`, which keeps the message | the default |
| `Cancelled` | `Cancelled` | the default |

A `Compaction` or `ResetToMetadata` becomes `TaskResultDatasetHardCompact` or
`TaskResultDatasetResetToMetadata`: with `CompactionResult::Success` for a `Success`, and `NothingToDo` for a
`NoOp`. `HeadMoved` becomes `TaskErrorDatasetCommit::RefMoved`, as above.

A `Verify` becomes `TaskResultDatasetVerify`. A failure with `VerificationFailed` becomes
`TaskErrorDatasetVerify::Inconsistent`, any other the general error (`TaskErrorDatasetVerify::task_error_of`,
which the runner of the legacy task uses as well).

A `SyncTo` of a push flow becomes `TaskResultDatasetPush`: with the `SyncResult` for a `Success`, and none for a
`NoOp`. Any failure becomes the general error with its message, as the runner of the legacy task records it.

A `Reset` becomes `TaskResultDatasetReset`. A `NoOp` has no heads, so the result repeats the new head of the
configuration, or its old head for a reset to the `Seed`, as both heads. Of its failures:

| Outcome of the `Reset` | Outcome on the flow |
| --- | --- |
| `Failed` with `HeadMoved`, not recoverable: the head was not the configured one | `TaskErrorDatasetReset::OldHeadMismatch` |
| `Failed` with `HeadMoved`, recoverable: it moved during the task | `TaskErrorDatasetCommit::RefMoved`, as above |
| `Failed` with `ResetHeadNotFound` | `TaskErrorDatasetReset::ResetHeadNotFound` |

A `WebhookDelivery` follows the defaults, except that `Failed` with `WebhookDeliveryFailed` becomes
`TaskErrorWebhookDelivery`. That error names the receiver's URL, which the task
[leaves out](task-resources.md#webhookdelivery), so `FlowControllerWebhookDeliver` reads it from the
subscription, a removed one included. If it finds none, the flow records the general error.

A `NoOp` does not say whether the ingest skipped its source as [uncacheable](polling-ingest.md#4-call-sequence),
which the flow shows. `FlowControllerIngest` asks the metadata of the dataset (`IngestFlowEvaluator`). If that
fails, it logs the error and records the source as cacheable: an error here would keep the flow from finishing.

An outcome the controller cannot convert, such as a result that does not decode, fails the flow for good with the
general error "The outcome of the task could not be read". `FlowTaskMessageConsumer` logs why: an error there would
stop the consumer, and with it every flow of the new task system.

#### Repeated and skipped states

A task can be queued again after its worker stopped, can finish without running, and its messages can
be delivered again:

| Progress | Effect |
| --- | --- |
| `Pending`, `Queued` | None; a flow whose task is queued again stays `Running` |
| `Running` again | Ignored; `running_since` keeps the first start |
| `Finished` without `Running` | The outcome is recorded, without a running time |
| `Finished` again, also while the flow waits for its retry | Ignored |
| Any, of an earlier task or after the flow has its outcome | Ignored |
| Any, of a task the flow never scheduled | Error for a legacy task; a `Task` resource is ignored |

`Flow::on_task_running` and `on_task_finished` ignore progress before they record an event, and return
`false`. The projection accepts a repeated `TaskRunning`, as stored histories contain them.

A `Task` resource whose flow does not exist has nobody to report to: `FlowTaskMessageConsumer` requests
its deletion, which cancels it, unless it already finished.

#### Cancellation

| Started by | Effect on the other side |
| --- | --- |
| Abort of the flow (`FlowAbortHelper::abort_flow`) | Cancels the unfinished task of the flow, as the next table says for each task system |
| Deletion of the `Task` resource | Once the task finishes as `Cancelled`, the flow is aborted and its active schedule paused, as if the flow was cancelled. If the worker completes its work anyway, the flow takes that outcome and the schedule goes on |

How an abort of the flow reaches its task:

| | Legacy task | `Task` resource |
| --- | --- | --- |
| When | In the transaction that aborts the flow | Later: the abort only says what happened to the flow |
| How | Cancelled directly | The projector of the [process state](#projector-reactions) posts `FlowProcessLifecycleMessage::FlowAborted`; `FlowTaskMessageConsumer` requests the deletion of the task |
| Which task | The one the flow waits for (`FlowState::awaited_task_id`), which can only be its latest | The flow's latest task (`FlowState::last_task_resource_id`) |
| Left alone | — | A finished task, such as the attempt of a flow aborted while waiting for its retry, or one whose deletion was requested already |
| A worker writing to the resource at that moment | — | The consumer retries on the conflict |

The snapshot of the resource says whether its task finished or its deletion was requested. The deletion is not requested inside the abort, as a conflict there would roll the abort back,
and stop a consumer that started it.

### Consumed messages

| Message | Handling |
| --- | --- |
| `TaskProgressMessage::{Running, Finished}` | `FlowTaskProgressService` moves the flow on ([progress of a task](#progress-of-a-task)) |
| `FlowTriggerUpdatedMessage`, active | `activate_flow_trigger`: schedule → enqueue an auto-polling flow, or re-plan the pending one ([§6](#deciding-the-activation-time)); reactive → `ensure_flow_sensor`, then a pending flow still batching is re-evaluated under the new rule |
| `FlowTriggerUpdatedMessage`, inactive | `FlowAbortHelper::deactivate_flow_trigger`: abort the pending flow (cancelling its task) and unregister the sensor |
| `FlowProcessLifecycleMessage::FlowAborted` | `FlowTaskMessageConsumer` cancels the `Task` resource of the flow ([cancellation](#cancellation)) |
| `FlowConfigurationUpdatedMessage` | `apply_configuration_to_pending_flow`: `Flow::apply_configuration`: the pending flow takes the new rule and retry policy as described in [§4](#state). Posted by `FlowConfigurationServiceImpl::set_configuration` |

### Run, cancel, query

`FlowRunServiceImpl`: `run_flow_manually` (a `Manual` cause, optional forced configuration),
`run_flow_automatically` (used by sensors and the ingest controller), and `cancel_flow_run`, which
aborts the flow via `FlowAbortHelper::abort_flow` (`Aborted`, and [cancellation](#cancellation) of its
unfinished task) and, if the binding has an active schedule, **pauses** the trigger as a user pause
(`FlowTriggerService::pause_active_schedule`).

`FlowQueryServiceImpl` is a thin read wrapper over `FlowEventStore`: list scoped flows with filters (type, status, initiator) and order, list initiators, filter scopes
that have flows, get one flow or several by ID (missing ones are skipped with a warning). It also
returns a flow's downstream activation links from `FlowActivationLinkRepository`.

---

## 8. Sensors and propagation

Sensors connect bindings: "when the scope I depend on succeeds, run my flow".

### Dispatcher

`FlowSensorDispatcherImpl` (`services/src/flow_sensor/flow_sensor_dispatcher_impl.rs`) is an
in-memory singleton. It holds one sensor per **output scope** and indexes which input scopes each
is sensitive to.

| Operation | Called by |
| --- | --- |
| `register_sensor` (fails if the scope already has one), then `sensor.on_activated` unless restoring | `FlowController::ensure_flow_sensor`, on reactive trigger activation and startup recovery |
| `find_sensor` + `update_rule` | `ensure_flow_sensor` when the sensor exists |
| `unregister_sensor` | trigger deactivation |
| `refresh_sensor_dependencies` | `DatasetDependenciesMessage::Updated` |
| `dispatch_input_flow_success(input_binding, cause)` | controllers' `propagate_success`; external dataset changes |

Dispatch routes **by the input scope only**: every sensor sensitive to a dataset scope hears about
every success on that dataset — ingest, transform, compaction, reset, external push.

Sensors live only in memory. They are rebuilt at startup for every enabled reactive trigger (see
[§7](#startup-recovery)) and later through trigger messages.

### Sensors

| Sensor | Output scope | Sensitive to | `on_activated` | `on_sensitized` |
| --- | --- | --- | --- | --- |
| `DerivedDatasetFlowSensor` (flow-dataset) | a derived dataset | its upstream datasets (`DependencyGraphService`) | `TransformFlowEvaluator`: if inputs have new data, runs the transform with one `NewData` cause per input | `NewData` → transform flow with the reactive rule; `Breaking` + `Recover` → reset-to-metadata flow; `Breaking` + `NoAction` → warning only |
| `DatasetUpdatedWebhookSensor` (flow-webhook) | a webhook subscription | the subscription's dataset | if the head moved past the subscription's watermark ([webhooks.md](webhooks.md#8-flow-integration)), runs the deliver flow with one `NewData` or `Breaking` cause | `NewData`, or `Breaking` + `Recover` → webhook deliver flow with the reactive rule; `Breaking` + `NoAction` → skipped; updates already covered by a catch-up → skipped |

`ReactiveRule { for_new_data: BatchingRule, for_breaking_change: BreakingChangeRule }` is set on the
trigger; batching itself happens in scheduling ([§6](#reactive-batching)), not in the sensor.

### Propagation

When a flow succeeds with a non-empty result, `FlowTaskProgressService` calls the controller's
`propagate_success`. A concurrent change of a downstream flow comes back as `SaveError::ConcurrentModification`,
through the sensors (`FlowSensorSensitizationError::ConcurrentModification`) and `RunFlowError`, so that the
consumer of a `Task` resource's progress can [process the message again](#progress-of-a-task). Dataset controllers turn the task result into a `ResourceUpdate` cause whose
source is `UpstreamFlow` and dispatch it with their own binding as input:

| Controller | Result → cause |
| --- | --- |
| Ingest | `Updated` → `NewData` from the result's `increment`. First, if `has_more` and the configuration sets `fetch_next_iteration`, runs the same binding again with `IterationFinished`. `UpToDate` → nothing |
| Transform | `Updated` → `NewData` from the result's `increment`. `UpToDate` → nothing |
| Compact | `Success` → `Breaking`; `NothingToDo` → nothing |
| Reset | head changed → `Breaking` |
| Reset to metadata | `Success` → `Breaking`, then re-activates the dataset's own sensor, so a derivative with a reactive trigger schedules its rebuild from its inputs immediately, under that trigger's batching rule, instead of waiting for the next input change |
| Verify | nothing: the dataset did not change |
| Push | nothing: the dataset did not change |

Breaking changes therefore cascade: with `Recover`, each downstream dataset resets to metadata in
turn, which dispatches `Breaking` again. With `NoAction`, the downstream transform will next fail
with the task error `InputDatasetCompacted`, which is unrecoverable
([task-system.md](task-system.md#71-update-dataset)).

---

## 9. Flow process state

A **flow process** is the long-lived view of one binding: is it healthy, failing, paused,
auto-stopped; when did it last run, when will it run next. It is a projection, maintained
asynchronously, used by GraphQL, by email notifications in downstream products, and — importantly
— by scheduling (throttling reads `last_attempt_at`).

### The event stream and its agent

Flow, trigger and configuration events share one global event-ID sequence and are read together
as `FlowSystemEvent`s through `FlowSystemEventBridge`. `FlowSystemEventAgentImpl`
(`services/src/flow_system_events/`) catches every `FlowSystemEventProjector` up on start, then on
every wakeup (`flow_system_events_ready`) or timeout:

```mermaid
flowchart TD
    W(["wakeup or timeout"]) --> P["next projector<br/>(discovered from the catalog)"]
    P --> F
    subgraph TX["one transaction per batch"]
        F["bridge.fetch_next_batch(projector, batch_size)<br/>after its stored watermark"] --> A["projector.apply(event) for each"]
        A --> M["bridge.mark_applied(projector, applied)<br/>watermark advances"]
    end
    M -- "batch was not empty" --> F
    M -- "shutdown requested" --> STOP(["run() returns"])
    M -- "empty batch" --> NEXT{"more projectors?"}
    TX -- "fetch, apply or mark error" --> ERR["log, flow_system_event_projector_failing = 1,<br/>retry on next wakeup; a failed commit is only logged"]
    ERR --> NEXT
    NEXT -- yes --> P
    NEXT -- no --> W
    W -- "shutdown during the wait" --> STOP
```

On Postgres the watermark is a `(tx_id, event_id)` pair and only events of transactions older than
every running one are read — the same scheme as the outbox, including the short re-check while
events are held back ([outbox.md](outbox.md#reading-below-the-oldest-running-transaction)).
SQLite orders by event ID alone. Two projectors run, each with its own watermark:
`FlowProcessStateProjector`, described below, and `FlowActivationLinkProjector`
([Flow activation links](#flow-activation-links)).

### State

`FlowProcessState` (`domain/src/entities/flow_process_state/flow_process_state.rs`): user intent,
stop policy, `consecutive_failures`, `last_success_at`, `last_failure_at`, `last_attempt_at`,
`next_planned_at`, `paused_at`, `running_since`, `auto_stopped_at` / `auto_stopped_reason`,
`effective_state`, and `last_applied_event_id`.

| Effective state | When |
| --- | --- |
| `Unconfigured` | no trigger (user intent `Undefined`), e.g. only manual runs |
| `PausedManual` | trigger paused by the user |
| `Active` | enabled, no consecutive failures |
| `Failing` | enabled, some failures below the stop threshold |
| `StoppedAuto` | auto-stopped by the stop policy or an unrecoverable failure |

### Projector reactions

| Event | Process state | Side effects (same transaction) |
| --- | --- | --- |
| Trigger `Created` / `Modified` | intent and stop policy; un-pausing from `StoppedAuto` resets failures; a stop policy the current failures already reach auto-stops at once (`StopPolicy`) | lifecycle messages; an auto-stop is applied as on `Completed` |
| Flow `ScheduledForActivation` | `next_planned_at` (enabled only) | — |
| Flow `TaskRunning` | `running_since` | — |
| Flow `Completed` | while enabled: success resets failures (and self-heals an auto-stop); failure counts up unless already auto-stopped | see below |
| Flow `Aborted`, or `TaskFinished` as cancelled | clears `running_since`; a process already deleted with its scope is not created again | posts `FlowProcessLifecycleMessage::FlowAborted` |
| Trigger `AutoStopped` / `ScopeRemoved`, configuration events | ignored | — |

On `Completed`:

1. Failure → post `FlowProcessLifecycleMessage::FailureRegistered`.
2. If the new state demands it: **auto-stop** — an unrecoverable failure stops at once
   (`UnrecoverableFailure`); otherwise `FlowTriggerStopPolicy::AfterConsecutiveFailures(n)` stops
   at n (`StopPolicy`). The projector calls `FlowTriggerService::apply_trigger_auto_stop_decision`
   and posts `TriggerAutoStopped`. A later success emits `ResumedFromAutoStop`, and the projector
   resumes the trigger.
3. On success, or a recoverable failure while the trigger stays active: late causes start a new
   flow (`schedule_late_flow_activations`, with no trigger rule — reactive batching does not apply).
4. If the trigger is an active schedule: enqueue the next auto-polling flow.

So **the projector is not read-only**: periodic continuation and auto-stop both depend on the
flow-system event agent running. Its writes produce new events that come back through it later.

Of `FlowProcessLifecycleMessage`, this repository consumes only `FlowAborted`
([cancellation](#cancellation)).

### Queries

`FlowProcessStateQuery`: `try_get_process_state`, `list_processes`
(filter by scope query, flow types, effective states, last-attempt window, last failure, next planned window, minimum failures;
ordered by last attempt, next planned, last failure, failures, state or type) and `rollup` (counts
per effective state and the worst failure streak).

### Flow activation links

A link `(upstream_flow_id, downstream_flow_id, activated_at)` says that a downstream flow was
activated by an upstream flow's success and took that activation on as one of its own causes, not a
late one. The link stays whatever the downstream flow's outcome, including an abort. It lets a
finished flow list the flows it started. Links are many-to-many: one success fans out to every
sensitive sensor ([§8](#sensors)), and reactive batching merges causes from several upstream flows
into one flow. Propagation runs in the transaction that completes the upstream flow, so every link
belongs to an upstream `Completed`.

`FlowActivationLinkProjector` (`services/src/flow_activation_links/`) reads only `Initiated` and
`ActivationCauseAdded` flow events; it skips the others without deserializing them.

| Event | Link when |
| --- | --- |
| `Initiated` | its cause names an upstream flow |
| `ActivationCauseAdded` | its cause names an upstream flow and is among the flow's `activation_causes`, not its late causes. A cause never moves between the two lists, so the projector checks the flow's latest state |

The upstream flow ID comes from the `FlowActivationCauseUpstreamExtractor` registered for the
cause's resource type; `DatasetResourceUpstreamFlowExtractor` (flow-dataset) returns it for the
`UpstreamFlow` source. Webhook deliveries carry the same dataset cause and need no extractor of
their own. Saving keeps the first link of a pair, so a replay changes nothing. A cause of an
unknown resource type, unreadable details, or a flow that cannot be loaded is skipped with a log
entry, so one bad event never blocks the projector; only internal errors make it retry the batch.

**Backfill.** The migration `*_flow_activation_links_backfill.sql` (both engines) derives links
from the stored flow events with the same rules in SQL, then seeds the projector's watermark at
the newest event, so the projector starts there without a replay. That SQL encodes today's serde
shape of `FlowEvent`, `FlowActivationCause` and `DatasetUpdateSource`. The projector's name is persisted with that watermark and must
not change.

---

## 10. Flow types

| Flow type | Controller | Scope | Configuration rule | Legacy task plan | Sensor |
| --- | --- | --- | --- | --- | --- |
| `dev.kamu.flow.dataset.ingest` | `FlowControllerIngest` | dataset | `FlowConfigRuleIngest` (`IngestRule`): `fetch_uncacheable`, `fetch_next_iteration` | `LogicalPlanDatasetUpdate` | — |
| `dev.kamu.flow.dataset.transform` | `FlowControllerTransform` | dataset | — | `LogicalPlanDatasetUpdate { fetch_uncacheable: false }` | `DerivedDatasetFlowSensor` |
| `dev.kamu.flow.dataset.compact` | `FlowControllerCompact` | dataset | `FlowConfigRuleCompact` (`CompactionRule`): max slice size and records, both > 0 | `LogicalPlanDatasetHardCompact` (limits `None` without a rule) | — |
| `dev.kamu.flow.dataset.reset` | `FlowControllerReset` | dataset | `FlowConfigRuleReset` (`ResetRule`): optional new and old heads; the rule itself is **required** | `LogicalPlanDatasetReset` | — |
| `dev.kamu.flow.dataset.reset_to_metadata` | `FlowControllerResetToMetadata` | dataset | — | `LogicalPlanDatasetResetToMetadata` | — |
| `dev.kamu.flow.dataset.verify` | `FlowControllerVerify` | dataset | `FlowConfigRuleVerify` (`VerifyRule`): `replay_transform`, off without a rule | `LogicalPlanDatasetVerify` | — |
| `dev.kamu.flow.dataset.push` | `FlowControllerPush` | dataset | `FlowConfigRulePush` (`PushRule`): destination, `force`, `create_if_not_exists`, given with each run | `LogicalPlanDatasetPush` | — |
| `dev.kamu.flow.webhook.deliver` | `FlowControllerWebhookDeliver` | webhook subscription | — | `LogicalPlanWebhookDeliver` | `DatasetUpdatedWebhookSensor` |
| `dev.kamu.flow.system.gc` | `FlowControllerSystemGC` | system | — | `LogicalPlanProbe` (a 20 s placeholder) | — |

Each controller also builds a `Task` resource:

- **`FlowControllerSystemGC`**: a `Probe` with the same 20 seconds, owned by the
  [node](identity.md#the-principal).
- **`FlowControllerTransform`**: a `Transform` of the dataset, in the account of its owner.
- **`FlowControllerIngest`**: a `PollingIngest` of the dataset, in the account of its owner, with
  `fetch_uncacheable` of the configuration.
- Both, for a dataset with a pull alias: a [`SyncFrom`](task-resources.md#syncfrom) from the alias's URL,
  without `auth`, so it uses the node's credentials. The flow records its result as that of a legacy pull.
- **`FlowControllerCompact`**: a `Compaction` of the dataset, in the account of its owner, with the limits of
  the configuration, if any.
- **`FlowControllerReset`**: a `Reset` of the dataset, in the account of its owner, with the heads of the
  configuration.
- **`FlowControllerResetToMetadata`**: a `ResetToMetadata` of the dataset, in the account of its owner.
- **`FlowControllerVerify`**: a `Verify` of the dataset, in the account of its owner, with `replay_transform` of the
  configuration.
- **`FlowControllerPush`**: a `SyncTo` of the dataset, in the account of its owner, with the destination and options
  of the configuration. The node creates it, yet it may not use what the node has access to
  ([`SyncFrom`](task-resources.md#syncfrom)): whoever started the flow, it sends only the credentials it names.
- **`FlowControllerWebhookDeliver`**: a `WebhookDelivery` to the subscription, in the account of the
  owner of its dataset. The flow of a subscription without a dataset, or of a deleted one, stays in the
  legacy task system.

Some pulled datasets stay in the legacy task system, which reports the failure if there is one:

| Pull alias | Why |
| --- | --- |
| Several | It is ambiguous (`DatasetUpdateKindResolver`) |
| Of an `odf+` repository, without an account | Its URL needs a call to the remote, and a flow builds its task inside a transaction (`RemoteDatasetUrlResolver::resolve_dataset_url_without_calls`) |
| Named by ID, or of an unknown repository | It has no URL |
| A URL with a user name, a password, a query or a fragment | Every reader of the task would see it (`SyncEndpointRules`) |

Any flow of a deleted dataset stays there too.

No API sets a trigger for the GC flow.

Flow type strings, scope attribute names and configuration `TYPE_ID`s are persisted in events;
use the `kamu-renaming-a-concept` skill before changing any of them.

### Webhook delivery

The webhook deliver flow is entirely driven by flow-system machinery:

- **Setup.** `FlowWebhooksEventBridge` reacts to the subscription enabling the `DATASET.REF.UPDATED`
  event by setting a reactive trigger (`BatchingRule::immediate()`, `BreakingChangeRule::Recover`,
  stop policy `AfterConsecutiveFailures(webhooks.maxConsecutiveFailures)`); disabling pauses it.
  `WebhookTriggerStartupRecoveryJob` reconciles triggers with subscription statuses on startup
  ([webhooks.md](webhooks.md#8-flow-integration)).
- **Payload.** Built with the task from all the flow's `ResourceUpdate` causes, so a
  batch of updates is one delivery, from the head the receiver already knows to the dataset's head
  when the delivery is built; its shape is in [webhooks.md](webhooks.md#payload).
- **Failure.** Delivery errors are recoverable task errors
  ([webhooks.md](webhooks.md#6-delivery)), retried only under a default retry policy
  for the flow type (`flowSystem.defaultRetryPolicies`, empty unless configured), since webhook
  bindings have no configuration; after the stop policy's consecutive failures the trigger is
  auto-stopped, and `FlowWebhooksEventBridge`, seeing `StoppedAutomatically` on a subscription
  scope, marks the subscription unreachable.

---

## 11. Scope removal and external events

### Scope removal

When a dataset is deleted (`DatasetLifecycleMessage::Deleted`, via `FlowDatasetsEventBridge`) or a
webhook subscription is deleted (via `FlowWebhooksEventBridge`, once per event type), every
`FlowScopeRemovalHandler` is called for the scope. Handlers match the scope exactly, so a deleted
dataset's webhook subscription scopes are not covered
([webhooks.md](webhooks.md#8-flow-integration)):

| Handler | Effect |
| --- | --- |
| `FlowTriggerServiceImpl` | triggers → `ScopeRemoved` (no `FlowTriggerUpdatedMessage`) |
| `FlowConfigurationServiceImpl` | configurations → `ScopeRemoved`: hidden from `find_configuration` and the active list until set again, which makes them active |
| `FlowAbortHelper` | aborts pending flows in the scope, cancelling their unfinished tasks |
| `FlowSensorDispatcherImpl` | drops the scope's sensor and its indexes |
| `FlowProcessStateProjector` | deletes the scope's process states |

Handler order is unspecified; each must be self-sufficient.

Activation links have no handler: the scope's flows and their events stay, and so do the links to
and from them. GraphQL hides what the caller can no longer read ([§12](#types)).

### Changes made outside flows

`FlowDatasetsEventBridge` also turns `DatasetExternallyChangedMessage` into dispatches, as if the
dataset's ingest flow had succeeded:

| Change | Cause |
| --- | --- |
| HTTP ingest (push API) | `NewData` from the increment, source `HttpIngest` |
| Smart-protocol push (`SmartTransferProtocolSync`) | `NewData`, source `SmartProtocolPush`; `Breaking` if the old head is no longer an ancestor (force push) |

Empty changes are skipped. Dependency updates refresh sensor inputs.

---

## 12. GraphQL API

Flows have **no query root of their own**: every flow query hangs off a dataset or an account,
and every flow mutation off a dataset. Rust paths below are relative to
`src/adapter/graphql/src`; schema field names are the camelCase forms of the Rust methods. The
GraphQL layer only calls the flow services (`FlowQueryService`, `FlowRunService`,
`FlowTriggerService`, `FlowConfigurationService`, `FlowProcessStateQuery`) — with two read-side
exceptions: `Flow.history` reads `FlowEventStore::get_events` directly, and `Flow.relatedTrigger`
loads triggers in bulk from `FlowTriggerEventStore`.

```mermaid
flowchart LR
    subgraph Q["Query"]
        DS["datasets.byId(id).flows"] --> DCFG["configs.byType(type)"]
        DS --> DTRG["triggers.byType(type)"]
        DS --> DRUN["runs: getFlow, listFlows, listFlowInitiators"]
        DS --> DPROC["processes: primary, webhooks { rollup, subprocesses }"]
        AC["accounts.byName(name).flows"] --> ARUN["runs: listFlows, listDatasetsWithFlow"]
        AC --> APROC["processes: primary/webhook/full rollups, primary/webhook/all cards"]
    end
    subgraph M["Mutation"]
        DSM["datasets.byId(id).flows"] --> MRUN["runs: trigger*Flow, cancelFlowRun"]
        DSM --> MTRG["triggers: setTrigger, pauseFlow(s), resumeFlow(s)"]
        DSM --> MCFG["configs: setIngestConfig, setCompactionConfig"]
    end
```

### Flow types in the schema

`DatasetFlowType` (`INGEST`, `EXECUTE_TRANSFORM`, `HARD_COMPACTION`, `RESET`, `RESET_TO_METADATA`, `VERIFY`)
maps to the flow type strings of [§10](#10-flow-types) in `scalars/flow_scalars.rs`
(`encode_dataset_flow_type` / `decode_dataset_flow_type`). The Rust `SystemFlowType` (only `GC`) is
not part of the schema. Webhook delivery flows have no enum value: they surface as webhook
processes and through run filters.

`ensure_expected_dataset_kind` (`mutations/flows_mut/flows_mut_utils.rs`) restricts types by dataset
kind: ingest and hard compaction need a root dataset, transform a derivative one, the resets and
verification any.

### Queries

| Schema path | Rust | Domain call |
| --- | --- | --- |
| `Dataset.flows.configs.byType(datasetFlowType)` | `queries/datasets/dataset_flow_configs.rs` | `FlowConfigurationService::find_configuration` |
| `Dataset.flows.triggers.byType(datasetFlowType)` | `queries/datasets/dataset_flow_triggers.rs` | `FlowTriggerService::find_trigger` |
| `Dataset.flows.runs.getFlow(flowId)` | `queries/datasets/dataset_flow_runs.rs` | `FlowQueryService::get_flow`, after checking the flow's scope is this dataset; otherwise `FlowNotFound`. A push or webhook delivery flow is `FlowNotFound` without `Maintain` too, as it shows a destination |
| `Dataset.flows.runs.listFlows(page, perPage, filters, order)` | same | `FlowQueryService::list_scoped_flows`, without push and webhook delivery flows for a caller without `Maintain` (`flow_types_visible_without_maintain`) |
| `Dataset.flows.runs.listFlowInitiators` | same | `list_scoped_flow_initiators` + `AccountService` |
| `Dataset.flows.processes.primary` | `queries/datasets/dataset_flow_processes.rs` | `FlowProcessStateQuery::try_get_process_state` for the ingest (root) or transform (derivative) binding; synthesizes an `Unconfigured` state if none |
| `Dataset.flows.processes.webhooks { rollup, subprocesses }` | `queries/webhooks/webhook_flow_subprocess_group.rs` | `FlowProcessStateQuery::rollup` / `list_processes` over the dataset's subscription scopes |
| `Account.flows.runs.listFlows(…)` | `queries/accounts/account_flow_runs.rs` | `list_scoped_flows` over the account's owned datasets. `Account.flows` is open only to the account itself or an administrator, so every flow type shows |
| `Account.flows.runs.listDatasetsWithFlow` | same | `FlowQueryService::list_flow_scopes_matching_scope_query` with the scope query `listFlows` uses unfiltered |
| `Account.flows.processes.{primaryRollup, webhookRollup, fullRollup}` | `queries/accounts/account_flow_processes.rs` | `FlowProcessStateQuery::rollup` |
| `Account.flows.processes.{primaryCards, webhookCards, allCards}` | same | `FlowProcessStateQuery::list_processes`; `allCards` returns the union `AccountFlowProcessCard = Dataset \| Webhook` |

"Primary" means the ingest and transform flow types; "webhook" means webhook delivery.

Run filters (`DatasetFlowFilters`, `AccountFlowFilters`): `byStatus`, `byInitiator` (one of `system`
or `accounts`), `byProcessType` (one of `primary { byFlowTypes }` or
`webhooks { subscriptionIds }`), and for accounts a required `byDatasetIds`; ordering
`FlowRunOrder`. The scope query is chosen in
`queries/flows/flow_query_utils.rs`: with no process type filter, a dataset query also matches the
dataset's webhook subscription scopes. An attribute with no accepted values matches no scope, so
an account without datasets lists no flows. Process filters (`FlowProcessFilters`) mirror
`FlowProcessListFilter` ([§9](#queries)); without `effectiveStateIn`, unconfigured processes are
excluded. Pagination is page-based, 15 per page by default.

### Mutations

Dataset mutations live under `mutations/flows_mut/`. Each leaf requires a logged-in user; reaching
`datasets.byId(…).flows` requires `Write` on the dataset and then `Maintain`
(`utils::check_dataset_maintain_access`).

| Mutation | Domain call | Checks before calling |
| --- | --- | --- |
| `runs.triggerIngestFlow(ingestConfigInput?)` | `FlowRunService::run_flow_manually` | root dataset with a polling source |
| `runs.triggerTransformFlow` | same | derivative with a transform, every input readable by the caller |
| `runs.triggerCompactionFlow(compactionConfigInput?)` | same | root; config validated |
| `runs.triggerResetFlow(resetConfigInput?)` | same | only with a reset config: the dataset has a head; a custom new head is a stored block other than the current head; an expected old head is the current head. Without an expected old head, the current head is passed |
| `runs.triggerResetToMetadataFlow` | same | — |
| `runs.triggerVerifyFlow(verifyConfigInput?)` | same | only with `replayTransform`: the replayed inputs are readable by the caller (below) |
| `runs.triggerPushFlow(pushConfigInput)` | same | no pending push flow; the destination's address; the sets that `auth` names (below) |
| `runs.cancelFlowRun(flowId)` | `FlowRunService::cancel_flow_run` | the flow belongs to this dataset |
| `triggers.setTrigger(datasetFlowType, triggerRuleInput, triggerStopPolicyInput)` | `FlowTriggerService::set_trigger` | schedules only for ingest and hard compaction, reactive rules only for transform; dataset kind; valid cron or batching; valid stop policy; flow preconditions |
| `triggers.pauseFlow(type)` / `pauseFlows` | `pause_flow_trigger` / `pause_flow_triggers_for_scopes` | — |
| `triggers.resumeFlow(type)` / `resumeFlows` | `resume_flow_trigger` / `resume_flow_triggers_for_scopes` | flow preconditions of each trigger it resumes, which for `resumeFlow` includes a trigger of a [removed scope](#11-scope-removal-and-external-events) it revives; `resumeFlows` resumes none if one fails |
| `configs.setIngestConfig(ingestConfigInput, retryPolicyInput?)` | `FlowConfigurationService::set_configuration` | root, flow preconditions |
| `configs.setCompactionConfig(compactionConfigInput, retryPolicyInput?)` | same | root, config validated |

`triggerVerifyFlow` with `replayTransform` checks that the caller can read every input of the replayed
transforms, also of transforms replaced since (`TransformInputsAccessChecker::check_replayed_inputs`). A
root has nothing to replay.

`triggerPushFlow` checks:

- no push flow of the dataset is pending, as it would take the trigger in without its destination;
- the destination has a network address, of at most 1 KiB;
- each set that `auth` names is in the account of the dataset's owner and usable by the caller. Its
  references become handles in the configuration (`SyncEndpointResolver`, which applying a task uses
  too).

A manual run passes the given configuration as a forced snapshot ([§6](#6-scheduling)); the stored
configuration is untouched. Reset, verify and push configurations can only be passed this way — there is no
setter, and a push flow takes no trigger.
Retry policies are set only together with an ingest or compaction configuration. Webhook flows are
driven by subscription mutations in the webhooks domain, which reach flows through
`FlowWebhooksEventBridge` ([§10](#webhook-delivery)).

Expected failures are returned as typed results, all with a `message`: `TriggerFlowResult`,
`SetFlowTriggerResult`, `SetFlowConfigResult`, `CancelFlowRunResult`, `GetFlowResult`, with variants
such as `FlowIncompatibleDatasetKind`, `FlowPreconditionsNotMet`, `FlowTypeIsNotSupported`,
`FlowInvalidRunConfigurations`, `FlowInvalidConfigInputError`, `FlowNotFound`. Only internal
errors and a refused resume become GraphQL errors: the resume mutations return a `Boolean`.

The flow preconditions of a transform include `Read` on every input for the caller
(`TransformInputsAccessChecker`, which also checks every [transform that becomes
active](dataset-sync.md#activated-transforms)). It names every input that fails, missing or unreadable
alike. A verification with a replay checks the inputs that the replay reads instead
(`TransformPlanner::get_verification_inputs`), by the rule of `VerifyJob`, and names them by ID.

### Types

| GraphQL type | Rust | Rendered from |
| --- | --- | --- |
| `Flow` | `queries/flows/flow.rs` | `FlowState`, built in batches by `Flow::build_batch` |
| `FlowStatus` | `scalars/flow_scalars.rs` | `WAITING`, `RUNNING`, `RETRYING`, `FINISHED` |
| `FlowDescription` union | `queries/flows/flow_description.rs` | per scope and flow type: polling ingest, push ingest, transform, hard compaction, reset, reset to metadata, verify, push, unknown; system GC; webhook deliver (target URL, label, event type). Successful task results appear here ([task-system.md](task-system.md#11-graphql-api)) |
| `FlowOutcome` union | `queries/flows/flow_outcome.rs` | `Success`, `Failed { reason: TaskFailureReason }`, `Aborted` |
| `FlowEvent` interface | `queries/flows/flow_event.rs` | one per domain event; `TaskScheduled`, `TaskRunning` and `TaskFinished` fold into `FlowEventTaskChanged { taskStatus, nextAttemptAt, task }` ([task details](#task-details-in-the-history)); `FlowEventCompleted.downstreamFlows` lists the flows the completion activated |
| `FlowDownstreamLink` | `queries/flows/flow_downstream_link.rs` | an activation link ([§9](#flow-activation-links)), also reachable as `Flow.downstreamFlows`: `flowId`, `activatedAt`, `datasetId` from the downstream scope, `dataset` as a `DatasetAccessResult` (`NotAccessible { id }` when deleted or unreadable), and `flow`, null unless the caller can read the dataset — and, for a webhook delivery, which exposes the target URL, maintain it |
| `FlowActivationCause` union | `queries/flows/flow_activation_cause.rs` | `Manual { initiator }`, `AutoPolling`, `DatasetUpdate { datasetId, dataset, source }`, `IterationFinished`; `dataset` is null when deleted or unreadable |
| `FlowStartCondition` union | `queries/flows/flow_start_condition.rs` | `Schedule`, `Throttling`, `Reactive` (batching rule, deadline, accumulated records, watermark change), `Executor { taskId }` |
| `FlowTrigger`, `FlowTriggerRuleInput`, `FlowTriggerStopPolicyInput` | `scalars/flow_trigger.rs` | schedule (`timeDelta` or `cron5ComponentExpression`) or reactive (`forNewData`: `immediate` / `buffering`; `forBreakingChange`: `NO_ACTION` / `RECOVER`); stop policy `never` / `afterConsecutiveFailures` |
| `FlowConfiguration`, `FlowConfigRule`, config inputs | `scalars/flow_configuration.rs`, `scalars/flow_config_push_input.rs` | ingest, compaction, reset (`custom { newHeadHash }` or `toSeed`, plus `oldHeadHash`), verify (`replayTransform`), push (destination URL and `auth` by set type, name and key; `force`; `createIfNotExists`) |
| `FlowRetryPolicy`, `FlowRetryPolicyInput` | `scalars/flow_retry_policy.rs` | max attempts, minimum delay, backoff type |
| `FlowProcessSummary`, `FlowProcessGroupRollup` | `scalars/flow_process_summary.rs`, `scalars/flow_process_group_rollup.rs` | `FlowProcessState`, rollups |

#### Task details in the history

`FlowEventTaskChanged.task` reads a task of the legacy task system from its own events. A task that
runs as a `Task` resource may have been purged, so its details come from the flow's events
(`FlowTaskRecord`). A flow does not follow its task once it is aborted: a task unfinished by then
shows as cancelled at that moment. A cancellation request that did not stop the task is not shown, and
`cancellationRequestedAt` of a cancelled task is when it finished, not when cancelling was requested.

`Dataset.permissions.flows` (`scalars/dataset/dataset_permissions.rs`) tells the UI what the caller
may do: `canView` (logged in with read access) and `canRun` (maintain access).

### Things to know

- **Unknown values panic.** `decode_dataset_flow_type` on an unknown flow type string and
  `FlowConfigRule` conversion on an unknown rule type panic instead of returning an error;
  activation-cause rendering on a non-dataset resource type returns an internal error.
- **Downstream links lag.** They come from an asynchronous projection, so right after a flow
  completes its `downstreamFlows` may still be empty. Batch loading is per flow: avoid the field in
  list fragments.
- **Time comes from the catalog.** Resolvers read the current time through `utils::system_time_now`,
  the `SystemTimeSource`, so a frozen clock (tests, e2e) applies to trigger, run and cancel requests.
- **A new flow type needs schema work**: an enum value or a process-type filter, a description
  variant, and, if it has a configuration, input and output types.

Tests: `src/adapter/graphql/tests/tests/flows/` (dataset runs, triggers, configs, processes; account
triggers and processes), with harnesses in `src/adapter/graphql/tests/utils/base_gql_flow_harness.rs`
and `base_gql_flow_runs_harness.rs`.

---

## 13. Storage

| Store | Postgres table(s) | Notes |
| --- | --- | --- |
| `FlowEventStore` | `flow_events`, `flows` | `flows` is a denormalized row per flow: type, scope, initiator, status, `last_event_id`, `scheduled_for_activation_at`, and its permanent `resource_id` ([resource ID](#resource-id-of-a-flow)) |
| `FlowTriggerEventStore` | `flow_trigger_events` | keyed by flow type + scope; the first event of each saved batch stores the event it was based on (`prev_event_id`, 0 for none), unique per binding, so concurrent writers collide |
| `FlowConfigurationEventStore` | `flow_configuration_events` | keyed by flow type + scope; the first event of each saved batch stores the event it was based on (`prev_event_id`, 0 for none), unique per binding, so concurrent writers collide |
| `FlowSystemEventBridge` | view `flow_system_events`, `flow_system_projected_offsets` | union of the three event tables; per-projector watermark |
| `FlowProcessStateRepository` / `Query` | `flow_process_states` | one row per binding, guarded by the last applied event ID |
| `FlowActivationLinkRepository` | `flow_activation_links` | keyed by (upstream, downstream) flow IDs; no foreign keys, never deleted |

The three event tables draw IDs from one sequence (on SQLite, a shared counter maintained by
triggers), which is what lets the bridge merge them into one ordered stream.

`FlowEventStore` queries that drive scheduling:

| Method | Purpose |
| --- | --- |
| `try_get_pending_flow(binding)` | the single non-finished flow of a binding |
| `nearest_flow_activation_moment()` | `MIN(scheduled_for_activation_at)` over waiting and retrying flows — the agent's sleep deadline |
| `get_flows_due_for_activation(up_to, after, limit)` | due flows, key-set paged by `(time, flow_id)` |
| `try_get_all_scope_pending_flows(scope)` | for aborting a scope |
| listing and counting by scope query, filters and order | `FlowQueryService`, GraphQL |

`save_events` on the flow store updates the `flows` row in the same statement as the optimistic
check (`last_event_id` must match), maintaining `scheduled_for_activation_at` from
`ScheduledForActivation` and `TaskFinished.next_attempt_at` and clearing it on `TaskScheduled` and
`Aborted`. Setting that column to a new non-null value is what fires the flow agent's wakeup on
Postgres.

Wakeup channels and their SQLite polling equivalents are in
[wakeup-listeners.md](wakeup-listeners.md#3-inventory).

---

## 14. Recipe: a new flow type

1. **Task type first**, if no existing one fits ([task-system.md](task-system.md#12-recipe-a-new-task-type)).
2. **Flow type constant** in the adapter, `dev.kamu.flow.<area>.<action>`, never renamed.
3. **Scope**: reuse a scope kind, or define one with a mandatory `type` attribute and query
   helpers.
4. **Configuration rule**, if the flow needs options: `flow_config_struct!` with a stable
   `TYPE_ID`. `from_flow_config` does not check the type, so check `rule_type` before decoding.
5. **Controller**: a dill component implementing `FlowController` with `FlowControllerMeta`.
   `build_task_logical_plan` reads the scope and the config snapshot; `build_task_request` does the
   same for a task that can run as a `Task` resource ([§7](#activation)), and `map_task_outcome` converts
   its typed results and errors ([§7](#progress-of-a-task)); `propagate_success`
   dispatches to sensors if others depend on this flow. Override `ensure_flow_sensor` if the type
   supports reactive triggers.
6. **Sensor**, for reactive triggers: implement `FlowSensor`; keep it idempotent, since it is
   re-registered on every restart and every trigger change.
7. **Scope removal**: make sure something calls the `FlowScopeRemovalHandler`s when the scope's
   owner is deleted.
   If its successes reach sensors as `ResourceUpdate` causes of a **new resource type**, register a
   `FlowActivationCauseUpstreamExtractor` for that type, or its downstream flows get no activation
   links ([§9](#flow-activation-links)).
8. **GraphQL**: expose the type, its description, configuration inputs and run mutation
   ([§12](#12-graphql-api)).
9. **Default retry policy** for the type, if wanted, in `flowSystem.defaultRetryPolicies`.
10. **Tests**: controller and sensor tests in the adapter's `tests/`; scheduling behaviour in
   `src/domain/flow-system/services/tests`.

---

## 15. Gotchas

### Behaviour by design

| Area | What happens |
| --- | --- |
| Throttling input | Throttling reads `last_attempt_at` from the asynchronous projection; if the projector lags or is stuck, throttling uses stale data |
| Continuation depends on the projector | A stuck flow-system event agent stops periodic flows, late-cause flows, auto-stop and the cancellation of `Task` resources of aborted flows, while flows already scheduled still run |
| Activation links lag | Links appear only after the projector applies the downstream flow's events; a stuck projector leaves `downstreamFlows` incomplete |
| Configuration changes | A pending flow takes a new rule and retry policy only until its first task is formed, so a retrying flow keeps both; a flow requested on demand keeps its rule even before that ([§4](#state)) |
| Late causes | Dropped when a flow ends unsuccessfully with its trigger stopped, or is aborted ([§5](#5-life-of-a-flow)) |
| Unconfigured bindings | Without a trigger, failures are not counted and nothing auto-stops |
| Manual cancel | Cancelling a flow, or deleting its `Task` resource, pauses the binding's schedule trigger as a user pause |
| Scope-removed triggers | Modifying a removed trigger revives it, so that a scope re-added with the same ID works again. `set_trigger` and `resume_flow_trigger` do not check liveness; callers that must not revive a trigger have to check |

---

## 16. File/crate reference map

| Concern | Path |
| --- | --- |
| Flow aggregate, state, events, causes, start conditions, outcome | `src/domain/flow-system/domain/src/aggregates/flow/`, `.../entities/flow/` |
| Trigger aggregate, rules, stop policy | `.../aggregates/flow_trigger/`, `.../entities/flow_trigger/`, `.../entities/shared/{schedule,reactive_rule,batching_rule}.rs` |
| Configuration aggregate, rule macro, retry policy | `.../aggregates/flow_configuration/`, `.../entities/flow_configuration/`, `.../entities/shared/retry_policy.rs` |
| Scope, binding, flow-system event | `.../entities/shared/{flow_scope,flow_binding,flow_system_event}.rs` |
| Process state | `.../entities/flow_process_state/` |
| Sensor trait | `.../entities/flow_sensor/flow_sensor.rs` |
| Controller trait, service and repository traits, messages | `.../services/`, `.../repos/`, `.../messages/`, `.../agents/` |
| Flow agent, scheduling, run/query, abort, GC controller, metrics | `src/domain/flow-system/services/src/flow/` |
| Trigger and configuration services | `src/domain/flow-system/services/src/flow_trigger/`, `.../flow_configuration/` |
| Sensor dispatcher | `src/domain/flow-system/services/src/flow_sensor/` |
| Flow-system event agent, projectors | `src/domain/flow-system/services/src/flow_system_events/`, `.../flow_process/`, `.../flow_activation_links/` |
| Activation link entity, repository, upstream extractor trait | `.../entities/flow/flow_activation_link.rs`, `.../repos/flow_activation_link_repository.rs`, `.../services/flow/flow_activation_cause_upstream_extractor.rs` |
| Storage per backend | `src/infra/flow-system/{inmem,postgres,sqlite}/src/` |
| Dataset controllers, sensor, config rules, scope, event bridge, upstream flow extractor | `src/adapter/flow-dataset/src/` |
| Webhook controller, sensor, scope, payload, bridge, recovery job | `src/adapter/flow-webhook/src/` |
| GraphQL queries, mutations, types | `src/adapter/graphql/src/queries/{flows,datasets/dataset_flow_*,accounts/account_flow_*}`, `src/adapter/graphql/src/mutations/flows_mut/`, `src/adapter/graphql/src/scalars/flow_*.rs` |
| Schema | `migrations/{postgres,sqlite}/*flow*` |
| Configuration | `src/app/cli/src/services/config/models.rs` (`FlowSystemConfig`, `BackgroundAgentsConfig`) |
