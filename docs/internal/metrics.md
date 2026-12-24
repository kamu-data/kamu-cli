# Prometheus Metrics & Alerting

> **Status:** stable. The single reference for the Prometheus metrics kamu-cli exports and the alerts
> we recommend on top of them. Alert rules themselves live in deployment repositories.
> Names and paths below are drawn from source — when they drift, treat the source as canonical and
> update this page.

---

## Quick-start

**One-paragraph mental model.** Components that want to export metrics implement `MetricsProvider`
and are registered in the dill catalog as singletons. At startup `observability::metrics::register_all`
collects every provider into one `prometheus::Registry`, which is served in text format at
`GET /system/metrics` (API server and web UI server) and, for one-off CLI commands, dumped to
`kamu.metrics.txt` with the `--metrics` flag. Exported metrics focus on **background agents**: they
work unattended, so their failures are silent unless measured.

| You want to… | Start at |
| --- | --- |
| Look up what a metric means | [§2 Catalog](#2-catalog) |
| Set up alerting for a deployment | [§4 Recommended alerts](#4-recommended-alerts) |
| Understand why these metrics and not others | [§3 Design decisions](#3-design-decisions) |
| Add a new metric | [§5 Recipe](#5-recipe-adding-metrics) |

---

## Table of contents

- [1. Exposure](#1-exposure)
- [2. Catalog](#2-catalog)
- [3. Design decisions](#3-design-decisions)
- [4. Recommended alerts](#4-recommended-alerts)
- [5. Recipe: adding metrics](#5-recipe-adding-metrics)
- [6. File reference map](#6-file-reference-map)

---

## 1. Exposure

| Where | How |
| --- | --- |
| `kamu system api-server` | `GET /system/metrics`, routed before the tracing layer so scrapes stay out of logs |
| `kamu ui` | same endpoint |
| Any CLI command | `kamu --metrics <command>` writes `kamu.metrics.txt` when the command ends |

Registration happens once, in `observability::metrics::register_all`, over every
`dyn MetricsProvider` in the catalog. Registering the same metric twice panics at startup, so a
provider must be a `#[scope(Singleton)]` component registered exactly once.

---

## 2. Catalog

### Wakeup listeners (wakeup-driven agents)

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `wakeup_listener_last_heartbeat_timestamp_seconds` | gauge | `agent` | Unix time when the agent's loop last proved alive: when it started, when it started or finished waiting for changes, and after every processed batch. An agent waits at least every `backgroundAgents.maxListeningTimeout` and a batch is short, so a stale value means its loop is hung. The task agent records it only while idle or taking a task, not while running one (see `task_agent_running_task_started_timestamp_seconds`) |

Recorded by the shared `HubWakeupListener` on every backend, so any wakeup-driven agent reports it
without code of its own ([wakeup-listeners.md](wakeup-listeners.md#monitoring)). `agent` is the
name of the agent the wakeup source serves, the same as its `agent_name()`:
`dev.kamu.utils.messaging.OutboxAgent`, `dev.kamu.domain.flow-system.FlowSystemEventAgent`,
`dev.kamu.domain.flow-system.FlowAgent`, `dev.kamu.domain.task-system.TaskAgent`.

### Background agent host

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `background_agent_running` | gauge | `agent` | `1` while the agent runs; `0` while it waits to be restarted, or after it stopped |
| `background_agent_restarts_total` | counter | `agent`, `reason` = `failed` / `panicked` / `completed` | Restarts of the agent after its run returned an error, panicked, or returned before a shutdown |
| `background_agent_last_failure_timestamp_seconds` | gauge | `agent` | Unix time of the agent's last error or panic; `0` if it never failed |

Recorded by `BackgroundAgentHost` for every agent it runs, with `agent` its `agent_name()`, as in
the wakeup listener metrics; label sets are pre-created at startup. How restarts work is in
[background-agents.md](background-agents.md#3-supervision).

### Housekeeping jobs

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `housekeeping_items_removed_total` | counter | `job`, `kind` | Items the job removed, by a kind the job defines: the resource type for `dev.kamu.domain.resources.ResourceRetentionJob` |
| `housekeeping_backlog` | gauge | `job` | Items still due after the job's last batch: counted once per pass, then lowered by what later batches remove; 0 when a pass ends |
| `housekeeping_last_pass_timestamp_seconds` | gauge | `job` | Unix time when the job's agent last finished a pass, leaving no backlog; `0` until it does |

Recorded by `HousekeepingAgent` for every enabled job, with `job` its `job_name()`, which is also
the agent name of the host's metrics; a CLI command's batch records only
`housekeeping_items_removed_total`. The agents have no wakeup listener: the last pass is their
heartbeat ([housekeeping.md](housekeeping.md#3-the-agent)).

### Task agent

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `task_agent_task_duration_seconds` | histogram | `plan_type`, `outcome` = `success` / `failed` / `cancelled` | Time from taking a task off the queue to its outcome. Its `_count` is the number of finished tasks. `cancelled` stays at 0: a cancelled queued task never reaches the agent, and a running one runs to its outcome |
| `task_agent_task_queue_wait_seconds` | histogram | — | Time a task waited in the queue before the agent took it. A webhook delivery retry is a new task, so each attempt waits anew |
| `task_agent_running_task_started_timestamp_seconds` | gauge | `executor` | Unix time when the task running on the executor started; `0` while it is idle |

`plan_type` is `LogicalPlan::plan_type` (e.g. `UpdateDataset`, `HardCompactDataset`, `ResetDataset`,
`DeliverWebhook`, `Probe`); label sets are pre-created at startup for every registered planner.
`executor` is `main`: the task agent runs one task at a time in-process. The label
is reserved for clustered deployments running tasks on several execution nodes.

### Task workers

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `task_worker_executions_running` | gauge | `kind` | Executions the kind's worker agent runs now, at most its concurrency |
| `task_worker_claims_total` | counter | `kind` | Queue entries the agent claimed and accepted |
| `task_worker_executions_ended_total` | counter | `kind`, `outcome` = `finished` / `errored` / `panicked` / `shut_down` / `abandoned` | Executions that ended. `finished`: the worker ended the claim itself; `abandoned`: a claim left by an earlier run, handed back when the agent started |
| `task_queue_entries` | gauge | `kind`, `state` = `queued` / `claimed` | Entries of the kind in the task queue |
| `task_queue_oldest_wait_seconds` | gauge | `kind` | How long the oldest unclaimed entry of the kind has waited; `0` when none waits |
| `task_worker_loop_errors_total` | counter | `kind` | Failed claims and queue reads; the agent retries at its next wakeup instead of restarting |
| `task_worker_denials_total` | counter | `kind`, `mode` = `enforce` / `log_only` | Dataset operations denied to the [identity of a task](task-resources.md#whom-a-task-runs-as) while it ran. `enforce`: the task failed; `log_only`: it ran on, and would fail under `Enforce`. A dataset that does not exist is not counted |

Recorded by `TaskWorkerAgent` ([task-resources.md](task-resources.md#5-worker-runtime)); the queue gauges
are read when the agent starts and after each of its waits, so they lag by at most
`maxListeningTimeout`. Label sets are pre-created when the agent is built. Denials are recorded
by `TaskDatasetOperationAuditor`; the log names the task, the identity, the operation and the dataset.

### Flow agent

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `flow_agent_activations_total` | counter | `flow_type`, `outcome` = `activated` / `refused` / `skipped` / `failed` | Activation attempts of due flows. `refused`: apply refused the flow's task, so the flow failed for good. `skipped`: the flow changed concurrently, re-read next pass. `failed`: retried after `flowSystem.awaitingStepSecs` |
| `flow_agent_activation_delay_seconds` | histogram | — | Time from a flow's scheduled activation moment to its activation; observed for `activated` only |

`flow_type` is the flow binding's type (e.g. `dev.kamu.flow.dataset.ingest`); label sets are
pre-created at startup for every registered flow controller.

### Flow completion

A flow completes once its final outcome is known: when its task finishes and no retry is left, when
apply refuses its task, or when it is aborted. Recorded by `FlowTaskProgressService` (task finished),
the flow agent (task refused) and `FlowAbortHelper` (abort).

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `flow_system_flow_duration_seconds` | histogram | `flow_type`, `outcome` = `success` / `failed` | Time from the flow's first activation (its first task scheduled) to its completion, across all its tasks and retry backoff. A flow refused before its first task has no such time |
| `flow_system_flow_retries` | histogram (buckets `0, 1, 2, 3, 5, 10`) | `flow_type`, `outcome` = `success` / `failed` | Retried task attempts of a completed flow: a flakiness indicator. Its `_count` is the number of completed flows |
| `flow_system_flows_aborted_total` | counter | `flow_type` | Flows aborted: by a user, or by removing their trigger or dataset |

A retried failure is not a completion: `failed` counts only flows that failed after exhausting
their retries (or on an unrecoverable error) — the failures users see.

### Flow system event agent

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `flow_system_event_projector_failing` | gauge | `projector` | `1` while the last attempt to apply a batch of flow system events to the projection failed. The batch is retried on every wakeup; until one succeeds, the projection makes no progress |

`projector` is `FlowSystemEventProjector::name()`:
`dev.kamu.domain.flow-system.FlowProcessStateProjector` or
`dev.kamu.domain.flow-system.FlowActivationLinkProjector`.

### Outbox agent

See [outbox.md §8](outbox.md#8-configuration--metrics) for how they are computed.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `outbox_messages_processed_total` | counter | `producer`, `consumer` | Messages consumed |
| `outbox_messages_pending_total` | gauge | `producer`, `consumer` | Best-effort backlog (latest message ID − consumed message ID) |
| `outbox_failed_consumers_total` | gauge | `producer`, `consumer` | `1` while the consumer is failed; it stays failed until restart |

Resource controllers are outbox consumers, so a controller stopped by a failure shows here under
its name, with `producer` `dev.kamu.domain.resources.ResourceService`
([resources-framework.md](resources-framework.md#resource-controllers)).

### S3

`S3Metrics` (`s3-utils`) records S3 API calls. kamu-cli itself does not register it; applications
embedding kamu that pass it to `S3Context` do.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `s3_api_call_count_successful_num_total` | counter | `storage_url`, `sdk_method` | Successful S3 calls |
| `s3_api_call_count_failed_num_total` | counter | `storage_url`, `sdk_method` | Failed S3 calls |
| `s3_api_request_time_s_hist` | histogram (default buckets) | `storage_url`, `sdk_method` | S3 call latency |

---

## 3. Design decisions

- **Measure silent degradation, not exits.** An agent that exits is restarted by its host, which
  `background_agent_running` and `background_agent_restarts_total` already show. What goes
  unnoticed is an agent that keeps running but is hung, saturated, lagging, or failing the
  same work in a loop. Every agent metric answers one such question.
- **One metric per question, few metrics overall.** Deliberately left out:
  - *queued task count* — needs a new store query; queue wait and the running task gauge already
    show saturation and stuck tasks;
  - *per-projector lag* — needs a query per projector; the failing gauge covers a stuck projection;
  - *tasks per flow* — equal to retries + 1 while a flow runs one task at a time; worth adding
    with composite flows.
- **Flow duration starts at the first activation.** The planned activation time moves earlier on a
  manual run or once batching is satisfied, so measuring from the first plan would count such flows
  as `0`. The first task's scheduling time never moves; retries keep it.
- **Aborts are counted, not timed.** An abort is a user's decision, so its timing says nothing about
  the system; a counter shows spikes. Only successful and failed flows get durations and retries.
- **Flow failures are not task failures.** A task failure that gets retried is visible in
  `task_agent_task_duration_seconds{outcome="failed"}`; a flow fails only when retries run out. A
  spike in flow failures points at configuration or an external dependency (API keys, sources).
- **Projector state mirrors outbox consumer state.** Both apply one ordered stream; a projection
  stuck on a batch is as serious as a failed outbox consumer, so both are `1`/`0` gauges to page on.
  They differ in recovery: a failed outbox consumer stays stopped until restart, a projector
  retries on every wakeup and clears the gauge once a batch succeeds.
- **The heartbeat lives in the wakeup layer.** Every agent waits through the shared
  `HubWakeupListener`, so recording there covers all of them, and any future wakeup-driven agent,
  with its label. It records on creation, so the series exists during the initial catch-up, and both
  on entering and on leaving the wait: the flow agent races the wait against its activation deadline
  and drops it when the deadline wins, so recording only on return would make a busy, healthy
  scheduler look hung.
- **Batches beat too.** Agents drain their whole backlog before waiting again, which after an outage
  can take minutes. So they call `WakeupListener::heartbeat()` after every batch (outbox iteration,
  projector batch, page of due flows, taken task): a stale value then means a single batch is stuck,
  not that the agent is busy.
- **Labelled by agent, with no code in agents.** Each wakeup source serves exactly one agent, so it
  labels its handles with that agent's name constant; alerts then name the agent directly.
- **Low-cardinality labels only.** Types and names from code (`plan_type`, `flow_type`,
  `projector`, `agent`, outbox producer/consumer names), never dataset, account, flow or task IDs.
- **A label must explain the value.** Task queue wait has no `plan_type`: the queue is FIFO, so a
  wait depends on the tasks ahead, not on the task's own type. Which types occupy the slot shows in
  `task_agent_task_duration_seconds` by `plan_type`. Task duration, in turn, is split by `outcome`:
  fast failures, timeouts and cancellations would otherwise distort the percentiles of real runs.
- **Counts come from histograms.** A histogram's `_count` already counts its events, so there is no
  separate counter for them (finished tasks are `task_agent_task_duration_seconds_count`, completed
  flows `flow_system_flow_retries_count`). Fewer metrics to keep consistent, and alerts on
  one metric.
- **Recorded on save, not on commit.** Flow completions and projector states are recorded inside
  their transaction (only the projector instance built there knows its name), so a rolled back
  transaction may count what did not happen, and a failing commit alone does not mark a projector
  failing. Metrics serve rates and alerts, not accounting; outcomes are persisted in the stores.
- **Pre-created label sets.** Counters and histograms are created at `0` for all known label values
  at startup (planners, flow controllers, outbox routes; projectors on their first batch).
  `increase()` over a series that appears only at its first increment misses that increment, so a
  first failure would otherwise not alert.
- **Buckets fit the measured spans.** Task duration and queue wait:
  `1s … 6h` (`1, 5, 15, 60, 300, 900, 1800, 3600, 7200, 21600`), since tasks range from no-op
  polls to large ingests. Flow duration adds `12h, 24h` for retry backoff. Activation delay:
  `10ms … 5min` (`0.01, 0.05, 0.1, 0.5, 1, 5, 15, 60, 300`), since activations are normally
  sub-second late. Flow retries: `0, 1, 2, 3, 5, 10` — `le="0"` separates flows that needed none.
- **Agent metrics use `SystemTimeSource`.** Task and flow timestamps and durations use the
  injected time source, so tests with `FakeSystemTimeSource` assert exact values; in production it
  is the wall clock. The wakeup heartbeat uses the wall clock directly, as waits run on real time on
  every backend.
- **Timestamps, not ages.** Gauges hold Unix times of the last event (`time() - x` in PromQL)
  rather than ages that would only update when the agent does — a hung agent could not update them.

---

## 4. Recommended alerts

Thresholds are starting points; tune them to the deployment (longest normal ingest,
`maxListeningTimeout`, scrape interval).

### Page — stuck, will not recover by itself

| Alert | Expression | Why |
| --- | --- | --- |
| Task stuck | `task_agent_running_task_started_timestamp_seconds > 0 and time() - task_agent_running_task_started_timestamp_seconds > 7200` | Fires per `executor`. An executor runs one task at a time: a stuck task blocks every flow waiting for it. Set above the p99 of `task_agent_task_duration_seconds{outcome="success"}` |
| Agent loop hung | `time() - wakeup_listener_last_heartbeat_timestamp_seconds{agent!="dev.kamu.domain.task-system.TaskAgent"} > 5 * <maxListeningTimeout>`, and for the task agent `time() - wakeup_listener_last_heartbeat_timestamp_seconds{agent="dev.kamu.domain.task-system.TaskAgent"} > 5 * <maxListeningTimeout> unless on() (max(task_agent_running_task_started_timestamp_seconds) > 0)`, `for: 2m` | Agents beat on every wait and batch; no heartbeat means the loop is blocked, even while draining a backlog. A task agent running a task does not beat, and "Task stuck" covers it. `for` rides over the gap between back-to-back tasks and over slow batches |
| Projector failing | `flow_system_event_projector_failing > 0`, `for: 5m` | The projection is stuck on a batch: flow process states (UI, stop policies) or downstream flow links go stale, depending on `projector`. `for` rides over transient errors, as every wakeup retries |
| Outbox consumer failed | `outbox_failed_consumers_total > 0` | The consumer stopped until restart; its producer's messages pile up for it |
| Agent down | `background_agent_running == 0`, `for: 5m` | The agent keeps failing and waits between restarts, so its work is not done; a fatal agent stops the server instead. `for` rides over a restart delay, at most `restartBackoff.maxDelay` |
| Metrics missing | `absent(wakeup_listener_last_heartbeat_timestamp_seconds)`, `for: 10m` | Scraping or wiring is broken — every other alert is silently off. `for` rides over startup, as the series appears once an agent's loop starts |

### Warning — degraded, still working

| Alert | Expression | Why |
| --- | --- | --- |
| Task failure rate | `sum by (plan_type) (increase(task_agent_task_duration_seconds_count{outcome="failed"}[30m])) / sum by (plan_type) (increase(task_agent_task_duration_seconds_count[30m])) > 0.2` and at least a few failures | Failing ingests / transforms, by kind |
| Flow failure rate | `sum by (flow_type) (increase(flow_system_flow_retries_count{outcome="failed"}[30m])) / sum by (flow_type) (increase(flow_system_flow_retries_count[30m])) > 0.2` and at least a few failures | Failures after retries — what users see. A spike points at configuration or an external dependency |
| Flow activations failing | `increase(flow_agent_activations_total{outcome="failed"}[15m]) > 0` | A failed flow is retried every `awaitingStepSecs`; a lasting increase means a flow stuck in retries |
| Scheduler lagging | `histogram_quantile(0.95, rate(flow_agent_activation_delay_seconds_bucket[10m])) > 60`, `for: 15m` | Slow database, exhausted connection pool, or a burst of due flows |
| Task worker failing to claim | `increase(task_worker_loop_errors_total[15m]) > 0`, `for: 15m` | The kind's agent keeps failing to claim or read the queue, usually the database: its queue does not move. It is not restarted, so "Agent restarting" stays quiet |
| Task denied | `increase(task_worker_denials_total{mode="log_only"}[1h]) > 0` | Before a switch to `Enforce`: tasks that would start to fail, named in the log |
| Task queue waiting | `task_queue_oldest_wait_seconds > 900`, `for: 15m` | Entries of the kind wait longer than its workers keep up with: concurrency too low, or a head blocking its concurrency key |
| Task slot saturated | `histogram_quantile(0.95, rate(task_agent_task_queue_wait_seconds_bucket[30m])) > 900`, `for: 30m` | More work than one task slot handles — a capacity signal |
| Outbox backlog growing | `outbox_messages_pending_total > 1000`, `for: 15m` | Consumers fall behind producers. Units are global message IDs, not messages of this producer: tune per deployment |
| Agent restarting | `increase(background_agent_restarts_total[15m]) > 0` | The agent failed, panicked or returned and was restarted; its logs say why. `reason="completed"` is a bug in the agent |
| Housekeeping falling behind | `time() - housekeeping_last_pass_timestamp_seconds > 3 * <interval>`, `for: 15m` | The job has not emptied its backlog for several intervals: it removes less than falls due, or its batches fail (see "Agent restarting"). `housekeeping_backlog` shows how far behind |

### Dashboards only

- Task duration p95 by `plan_type` of successful tasks against `offset 1d` — regressions.
- `rate(flow_agent_activations_total{outcome="skipped"}[5m])` — near zero on one instance; growth
  means concurrent writers to the same flows.
- `rate(outbox_messages_processed_total[5m])` per consumer — throughput.
- Flow flakiness: share of successful flows that needed retries,
  `1 - sum by (flow_type) (increase(flow_system_flow_retries_bucket{le="0", outcome="success"}[1d])) / sum by (flow_type) (increase(flow_system_flow_retries_count{outcome="success"}[1d]))`.
- Successful flow duration p95 by `flow_type` against `offset 1d` — end-to-end regressions.
- `increase(flow_system_flows_aborted_total[1h])` — abort spikes, e.g. mass trigger removals.
- `sum by (job, kind) (increase(housekeeping_items_removed_total[1d]))` and `housekeeping_backlog` —
  what housekeeping removes, and whether it keeps up.

---

## 5. Recipe: adding metrics

Follow `OutboxAgentMetrics` or `TaskAgentMetrics`:

1. A struct with public `prometheus` metric fields, next to the component it measures:

   ```rust
   #[component(pub)]
   #[interface(dyn MetricsProvider)]
   #[scope(Singleton)]
   impl TaskAgentMetrics {
       pub fn new() -> Self { /* HistogramVec::new(HistogramOpts::new(name, help), &labels) ... */ }
   }

   impl MetricsProvider for TaskAgentMetrics {
       fn register(&self, reg: &prometheus::Registry) -> prometheus::Result<()> {
           reg.register(Box::new(self.task_duration_seconds.clone()))?;
           Ok(())
       }
   }
   ```

2. Recording methods (`on_task_finished(...)`) on the struct, so call sites stay one line and label
   values are spelled in one place. Pre-create label sets in an `init` method called at startup.
3. Inject it as `Arc<...Metrics>` where it is recorded; register it once — in the domain's
   `register_dependencies`, or in `src/app/cli/src/app.rs` for utility crates.
4. Test catalogs that build the component directly must add the metrics component too. Assert
   through harness helpers reading the fields (`.get()`, `.get_sample_count()`), e.g.
   `TaskAgentHarness::finished_tasks`.
5. Add the metric to [§2](#2-catalog), and an alert to [§4](#4-recommended-alerts) if it answers an
   alertable question.

Naming: `<component>_<what>_<unit>` with Prometheus suffixes — `_total` for counters, `_seconds`
for durations, `_timestamp_seconds` for Unix times. The gauges `outbox_messages_pending_total` and
`outbox_failed_consumers_total` predate this rule and keep their names for compatibility.

---

## 6. File reference map

| What | File |
| --- | --- |
| `MetricsProvider`, `register_all`, `/system/metrics` handler | `src/utils/observability/src/metrics.rs` |
| `WakeupListenerMetrics` | `src/utils/wakeup-listener/src/wakeup_listener_metrics.rs` (recorded in `hub_wakeup_listener.rs`) |
| `BackgroundAgentHostMetrics` | `src/utils/background-agent-host/src/background_agent_host_metrics.rs` (recorded in `background_agent_supervisor.rs`) |
| `HousekeepingMetrics` | `src/utils/background-agent-host/src/housekeeping/housekeeping_metrics.rs` (recorded in `housekeeping_agent.rs`) |
| `TaskAgentMetrics` | `src/domain/task-system/services/src/task_agent_metrics.rs` |
| `TaskWorkerMetrics` | `src/domain/task-system/services/src/workers/task_worker_metrics.rs` (recorded in `task_worker_agent.rs`) |
| `FlowAgentMetrics` | `src/domain/flow-system/services/src/flow/flow_agent_metrics.rs` |
| `FlowCompletionMetrics` | `src/domain/flow-system/services/src/flow/flow_completion_metrics.rs` (recorded in `flow_agent_impl.rs`, `flow_abort_helper.rs`) |
| `FlowSystemEventAgentMetrics` | `src/domain/flow-system/services/src/flow_system_events/flow_system_event_agent_metrics.rs` |
| `OutboxAgentMetrics` | `src/utils/messaging-outbox/src/agent/outbox_agent_metrics.rs` |
| `S3Metrics` | `src/utils/s3-utils/src/s3_metrics.rs` |
| Registry, `--metrics` dump | `src/app/cli/src/app.rs` |
| Endpoint routing | `src/app/cli/src/explore/api_server.rs`, `web_ui_server.rs` |
