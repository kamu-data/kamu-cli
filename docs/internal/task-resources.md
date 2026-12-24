# Task Resources — Architecture

> **Status:** in progress; [some kinds](#6-running-a-task) have no worker yet. The flow system runs its
> work as the tasks of [task-system.md](task-system.md). In the `New` mode of
> [`flowSystem.taskSystem`](flow-system.md#activation), some flows
> [run theirs as `Task` resources](flow-system.md#10-flow-types).
> Type names and paths below are drawn from source — when they drift, treat the source as canonical
> and update this page.

---

## Agent / newcomer quick-start

**Mental model.** A task is a declarative resource. A user applies a manifest; apply resolves the
target dataset and stores an immutable spec. The **task controller** admits the task into the **task
queue**, or rejects it when no worker serves its kind. The **worker agent** of the kind claims the
entry, and the worker does the work and records the outcome in the task's status conditions. Then the
task is deleted, and stays readable until its retention ends. Deleting it earlier cancels it.

**Where to start reading, by intent:**

| You want to… | Start at |
| --- | --- |
| List, follow and cancel tasks | [§2 Task resource](#2-task-resource), "Commands and API" |
| Know how a task is admitted, rejected or cancelled | [§3 Task controller](#3-task-controller) |
| Know how the per-kind queue claims and orders entries | [§4 Task queue](#4-task-queue) |
| Know how a worker agent runs the tasks of its kind | [§5 Worker runtime](#5-worker-runtime) |
| Know what a worker does with its task, or add a worker | [§6 Running a task](#6-running-a-task) |
| Find the file for X | [§7 Reference map](#7-filecrate-reference-map) |

---

## 1. Purpose & scope

This page covers the `Task` resource type, its controller, its queue and its workers. Out of scope,
each with its own owner:

| Topic | Owner |
| --- | --- |
| The legacy tasks of the flow system: the `Task` aggregate, its agent, planners and runners | [task-system.md](task-system.md) |
| When a flow runs as a `Task` resource, how it is created, and how the flow follows it | [flow-system.md](flow-system.md#activation) |
| What `Task` shares with every resource type: apply, conditions, controllers, retention, the CLI | [resources-framework.md](resources-framework.md) |
| How agents sleep and wake when a queue changes | [wakeup-listeners.md](wakeup-listeners.md) |
| How agents are hosted and restarted | [background-agents.md](background-agents.md) |
| Worker metrics | [metrics.md](metrics.md#task-workers) |

Both task systems live in the same crates (`kamu-task-system`, `kamu-task-system-services`,
`kamu-task-system-{inmem,postgres,sqlite}`) and share no types or tables. The similar names are easy
to confuse: `TaskWorker`, `TaskQueueRepository` and `TaskResource` belong here, `TaskRunner`,
`TaskEventStore` and the aggregate `Task` there.

---

## 2. Task resource

A task is also an ordinary resource of type `Task` (`TaskResource`, schema
`https://opendatafabric.org/schemas/tasks/v1alpha1/Task`), following RFC-019 and ODF's Tasks and Flows
spec: an immutable spec holds the intent, and status conditions hold everything learned while
executing it. Its lifecycle controller ([§3](#3-task-controller)) admits, rejects, cancels and finalizes tasks. The type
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

The stored form is generic: `kind`, ODF's common fields, the target, and the kind's other fields as
the kind gave them. A worker or a flow reads and writes those fields as the kind's typed spec
(`TypedTaskKind::read` and `spec`), so the task system never parses them.

`TaskResourceSpecInput` holds either form: a manifest before apply, the stored form after. Reading
JSON tries the stored form first. Creating a task (`ResourceValidateSpec::validate`) accepts only a
spec in the stored form with its common fields canonical. The rules of its kind are checked once, by
its plug-in during apply, which every creation goes through. Loading one checks only the form, so a rule
added later does not make stored tasks unreadable.

**Kinds are plug-ins.** The task system knows a kind only through its `TaskKindSpec`, registered by
the crate that runs it, and collected by `TaskKindRegistry`: what its manifest accepts, how apply
prepares it, its concurrency key, and whether reading a task takes `Maintain`. Reading a task whose
kind this node has no plug-in for takes `Maintain`. Most kinds implement
`TypedTaskKind` instead, a typed form of the spec that workers read and flows build, which the generic
`TypedTaskKindSpec<K>` plugs in. A kind no plug-in serves is refused at apply.

| Rule | Where |
| --- | --- |
| The common fields, the target, a kind without a plug-in | The task system: `TaskSpecPreApply` |
| `Probe`'s fields and limits | The task system, its own kind (`ProbeTaskKind`) |
| The fields, defaults, limits and concurrency key of a dataset kind; sync endpoints, credentials and address rules | `kamu-adapter-task-dataset`: `task_kinds/`, `sync/` |
| `WebhookDelivery`'s fields, retry limits and concurrency key; its `WebhookDeliveryProgress` condition | `kamu-adapter-task-webhook` |

A test of the app's catalog checks that every kind with a worker has a plug-in, and every plug-in a
worker. `GarbageCollection` is the exception: apply accepts it, and admission refuses it until it has
a worker.

**Apply** (`TaskSpecPreApply`) canonicalizes the spec once, before anything is stored:

- It resolves the target through `DatasetEntryService::resolve_dataset_handle`, in the account the
  task is applied in. A reference with an ID or DID picks the dataset by that alone, since its name
  and account go stale on a rename; while it picks the stored target, the stored target is kept, so
  a re-apply stays identical.
- It runs before the operation guard, so it answers a dataset the applying principal cannot read
  with the same `ReferencedObjectMissing` as a missing one (`TaskTargetAccessHelper`, shared with the
  guard).
- It requires `target` for every kind that has one, since no flow run supplies it.
- It refuses `serviceAccount` until service accounts exist.
- It refuses a kind no plug-in serves, among them those whose other references the node cannot
  resolve yet: `Ingest` (`Source`) and `WebhookCall` (`WebhookEndpoint`).
- It takes the other spellings of a kind that ODF accepts, such as `syncFrom` (`TaskKindSpec::aliases`),
  and stores the kind's own name.
- The rest is the kind's plug-in's (`TaskKindSpec::prepare`), as below.
- It keeps the stored spec when the prepared one means the same task (`TaskKindSpec::same_spec`):
  for an ODF kind, a field written with its default value equals one left out, as ODF's types
  compare them. A re-apply that only adds or drops such a field changes nothing.
- For a `SyncFrom` or a `SyncTo`, the plug-in resolves the endpoint (`SyncEndpointResolver`, which the
  [push mutation](flow-system.md#mutations) uses too). Each value of `source.auth` or
  `destination.auth` becomes a `ValueHandle` as the applying principal sees it (over
  `ConfigValueResolver`,
  [resources-framework.md](resources-framework.md#values-referenced-by-other-resources)): a name is
  looked up in the task's account, and a set the principal may not use is `ReferencedObjectMissing`.
  A stored spec sent back names its sets by ID, and is resolved the same way, so no one can paste a
  handle of another account's set.
- The same resolver checks the URL and the credentials (`SyncEndpointRules`, which the worker
  applies again):

  | Rule | Applies to |
  | --- | --- |
  | No user name, password, query or fragment in the URL: every reader of the task sees it | everyone |
  | `odf+http(s)`, `http(s)`, `s3` and `s3+http(s)` URLs only, as the others reach what only the node may use, such as its disk | everyone but administrators |
  | `Bearer` and `Headers` fit only HTTP URLs, `Aws` only S3 ones; `Aws` takes both keys or neither, and an `endpoint` only for an `s3://` URL; header names are valid | everyone |
  | No push to `ipfs` or `ipns` URLs: an `ipns` push publishes under a key of the node, and an `ipfs` address changes with every update | everyone |
  | No push to plain `http(s)` URLs, which are read-only; `odf+http(s)` ones push | everyone |
  | A well-formed S3 URL and `endpoint`, as below; other forms would stop the worker | everyone |
  | The host is at a public address, as below | everyone but administrators |

  An S3 URL names its host: the bucket for `s3://`, which takes no port, the store for
  `s3+http(s)://`. An `endpoint` is an `http(s)` address and nothing more.

  The host checked is the URL's, or for an `s3://` URL its `endpoint`'s (`SyncEndpointRules::check_hosts`). A public address is none of loopback, private, link-local,
  shared (`100.64.0.0/10`), unspecified, nor an IPv6 address embedding one. A host name is
  resolved, and one that does not resolve passes, as the transfer's own resolver refuses it. In E2E
  mode (`SyncAddressConfig::loopback_hosts_only`) only loopback addresses pass instead, and a name
  that does not resolve is refused.
- It fills every declared default, and caps a `Probe`'s `duration` at a day: values near the limit
  of the duration format do not read back once written. It also caps a `Probe`'s `concurrencyKey` at
  256 characters, since the queue indexes the key and an index entry has a size limit, and for the same
  reason the destination URL of a `SyncTo` at 1 KiB.
- It keeps the `maxSliceSize` of a `Compaction` exact. The usual text of a size rounds it to a tenth of
  its unit, so a size that would change is stored in bytes, as `300000000 B`.

The spec is immutable: `validate_spec_change` refuses every change, so a changed spec is rejected in
plan and apply, and an identical one is a no-op.

**Conditions.** All are scoped to the `Task` type (`TaskResource::CONDITION_APPLICATIONS`), with these
size limits. The crate of a kind registers the conditions only its worker writes, as task-webhook does
`WebhookDeliveryProgress`:

| Condition | Owner | Writers | Carried | Limit |
| --- | --- | --- | --- | --- |
| `TaskStatus` | ODF | Apply (`Pending`), the controller, workers | yes | 1 KiB |
| `TaskOutcome` | ODF | Workers; the controller for rejection and cancellation | yes | 16 KiB |
| `TaskPlan` | ODF | Workers | no | 64 KiB |
| `TaskTiming` | Kamu | Whoever writes a `TaskStatus` transition, in the same patch | yes | 1 KiB |
| `TaskExecutionIdentity` | Kamu | The controller at admission | yes | 4 KiB |
| `WebhookDeliveryProgress` | Kamu | The [`WebhookDelivery`](#webhookdelivery) worker | no | 1 KiB |

`TaskStatusRules` checks every condition patch:

- `TaskStatus` is present and moves only `Pending → Queued | Finished`, `Queued → Running | Finished`
  and `Running → Queued | Finished`.
- `TaskOutcome` exists exactly when the status is `Finished`.
- `TaskOutcome`, `TaskExecutionIdentity` and each `TaskTiming` field never change once set.
- `queuedAt`, `startedAt` and `finishedAt` are written by the first transition into `Queued`,
  `Running` and `Finished`, which must write them, and by no other patch.
- `cancellationRequestedAt` is written only by the transition into `Finished`, whose writer sees
  whether deletion was requested before the task finished.

Error payloads of a failed outcome (such as `UnsupportedTaskKind` and `ExecutionAttemptsExhausted`)
implement `TaskErrorPayload`, which writes them as an ODF `TaskError` with a short `kind`. A failure no worker
classified has no `error` at all.

**Access** (`TaskResourceOperationGuard`, `TaskResourcePlacement`). A task lands in the account that
owns its target, and an explicit account that differs is rejected. The node and administrators pass
every check.

| Operation | Allowed to |
| --- | --- |
| Create, update | Anyone who maintains the target, as the task runs with [their own permissions](#whom-a-task-runs-as). A `Probe` has no target: administrators only |
| Read | The account itself, and anyone who reads the target. A `SyncFrom` or `SyncTo` takes `Maintain` on it, as its spec names the remote and the secret sets it uses |
| Delete (cancel) | The account itself, and anyone who maintains the target |
| List another account | Administrators; with `--target`, anyone who maintains all the given datasets |

A principal who cannot read the target does not see the task at all, nor a sync whose target they
do not maintain. A task without a target is visible to its own account only. A search is allowed or
refused as a whole and cannot leave the syncs out, so listing by target takes `Maintain`, though a
reader may get each other task by its ID.

**Commands and API.** Tasks have no commands or GraphQL operations of their own; the generic
[resource commands](resources-framework.md#12-cli) and queries cover them:

| To | Use |
| --- | --- |
| Create one | `kamu apply` with a manifest without a name, which gets a [generated one](resources-framework.md#generated-names) each time |
| List those of some datasets | `kamu list tasks --target <alias, DID or pattern>`, repeatable, finished ones with `--include-deleted` |
| See how one went | `kamu list tasks -w` in one row, `kamu get tasks/<name or ID>` in full |
| Follow them as they run | `kamu list tasks --watch`, or `kamu get tasks/<name or ID> --watch` until it has finished |
| Cancel one | `kamu delete tasks/<name or ID>`, with `--wait` until it has stopped |

- Cancelling a task that a flow runs also [aborts the flow and pauses its
  schedule](flow-system.md#cancellation).
- `TaskListColumns` defines the columns of a listing: kind, target, status, outcome, creation and
  finish times, and with `-w` the start time and the error on one line. A task whose conditions do
  not decode leaves those cells empty and logs a warning.
- The task's target is its [target dataset](resources-framework.md#target-dataset) in the framework,
  which makes `--target` work and puts the search in the accounts of the datasets' owners.
- A task in another account is found by its ID, not by its name.

**Schemas.** Each document sits in the `schemas/tasks/v1alpha1/` folder of the crate that owns its
type: the task system keeps `Task`, `Probe`, its conditions and the shared errors, and each kind's
crate the documents of its kind, plans, results and errors. Each Kamu kind has a stored and an input
schema (`TaskKindSpec::documents`). Both inherit the common fields from ODF's kind definitions and add
only their own fields. Kamu's `TaskSpec` and `TaskSpecInput` add the Kamu kinds to ODF's; they are
generated into `resources/schemas/tasks/` from the registered kinds (`make resources`). `Task` takes
`TaskSpecInput` as its spec, and every spec valid against ODF's schema stays valid against Kamu's. RFC-019 names a custom
kind by its schema URI, but ODF's `TaskSpecInput` lists only ODF's kinds, so a manifest of a Kamu
kind validates against Kamu's `Task.json`, not the ODF schema its `$schema` names. Tests keep each
document in step with its Rust type.

---

## 3. Task controller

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
task deleted. Each step reads the task anew; a step another writer interrupts is redone
(`ConflictRetry`, shared with the simple controller).

**Admission** of a `Pending` task, in two transactions:

1. Begin the reconciliation, committed first: a restart resumes from it, since the startup scan finds
   the task not reconciled.
2. Decide and record, in one transaction:
   - **Admit**, when a worker serves the kind (`TaskWorkerRegistry`): the queue entry (kind and
     concurrency key from the kind's plug-in), `TaskStatus: Queued` with `queuedAt` and `TaskExecutionIdentity`,
     then `Ready`. The identity is the creator's principal from `CreationProvenance`. A task that the
     node created, such as one of a flow, gets the account that owns it, or the node when the node
     owns it. The queue's own wakeup reaches the workers.
   - **Reject** otherwise: a `ReconciliationError`, then `Finished` with an unrecoverable `Failed`
     outcome whose `error` is `UnsupportedTaskKind`, then a deletion request. The outcome is the
     lasting record: completing the deletion removes the `ReconciliationError`.

A task past `Pending` that needs reconciliation again, such as after a label edit, only gets its
generation recorded as reconciled.

Admission checks no permissions and does not look the target up again. Apply checks the caller. The
[operation job](dataset-operations.md#5-who-runs-it) that a worker of a dataset kind runs checks the
permission the operation needs [for the identity of the task](#whom-a-task-runs-as), so a change in between is seen
there. Admission runs right after apply, so a check there would catch nothing these two miss.

**Cancellation and finalization** of a task whose deletion was requested:

| `TaskStatus` | Step |
| --- | --- |
| `Pending` | One transaction: `Finished` with `Cancelled` and `cancellationRequestedAt`, then complete the deletion |
| `Queued` | One transaction: remove the queue entry, record the same, then complete the deletion |
| `Running` | Wait: the worker records its outcome, whose status update brings the task back |
| `Finished` | Complete the deletion |

`TaskQueueService` is the only writer of the queue entry and of the lifecycle conditions. It makes a
queue change and the status change that records it together, in the caller's transaction: enqueue with
`Queued`, and removal with `Cancelled`, next to the claim and the changes of a claimed entry
([§6](#6-running-a-task)). An entry already queued, or claimed meanwhile, interrupts the step, which
is redone on the current state.

---

## 4. Task queue

The table `task_queue` holds the admitted tasks for workers that run one task kind each. It knows a
task only by its ID, its kind and an optional concurrency key, never its spec or status. Its rows are plain state, not events: an entry lives from
enqueue until its task completes or is removed, and its **claim** (`claim_token`, `worker_id`,
`claimed_at`) says which worker runs it now. The trait is `TaskQueueRepository`; every method
changes at most one entry, in the caller's transaction.

| Operation | Rule |
| --- | --- |
| `enqueue` | Adds an entry with the next `sequence`; a task is queued at most once (`AlreadyQueued`, which leaves the transaction usable) |
| `claim(kind, worker, now, skipped_sequences)` | Sets a fresh claim on the first candidate of the kind, below, other than the skipped entries; `None` when there is none. A skipped entry still holds back the later entries of its key |
| `verify_claim(token)` | Whether the claim is held; holds the entry's row lock until the transaction ends, so a fenced write cannot outlive its claim. `ConcurrentWrite` on SQLite, below |
| `requeue(token, count_attempt)` | Clears the claim; the entry is claimable again at once, keeping its `sequence`. `count_attempt` adds to `reschedule_attempts` |
| `list_claimed(kind)` | Claimed entries of a kind, oldest first |
| `complete(token)` | Deletes a claimed entry |
| `remove(task_id)` | Deletes an unclaimed entry; `NotWaiting` if a worker holds it or it is gone |
| `stats` | Per kind: queued and claimed entries, the oldest queued `enqueued_at` |

A stale token fails `requeue` and `complete` with `ClaimNotHeld`, and `verify_claim` returns
`false`.

### Order

- **Across keys:** first in, first out, by `sequence`.
- **One claim per concurrency key:** a partial unique index on `concurrency_key` over claimed
  entries.
- **Head of line:** an entry is a candidate only if no entry of its key is claimed and none older
  is waiting, whatever their kinds.
- **No key:** the entry is independent of every other entry.

The key of a task that moves a dataset's `HEAD` is the dataset, so its writers run one at a time. A
`SyncTo` has its destination URL as the key, with the host in lower case and a trailing `/`, so two
pushes to one address never run together.

A unique index alone would not give order: workers of two kinds could pick successive entries of
one key. Head of line offers only the oldest; the index stays as the backstop for entries whose
sequence order differs from their commit order.

### Claims without locks

`claim` reads the first candidate without a lock, then sets the claim with
`UPDATE … WHERE task_id = $1 AND claim_token IS NULL`. Zero updated rows, or a unique violation
on the key, is `ClaimTaskError::LostRace`. So is, on SQLite, a write that another process committed
since the transaction began reading (`SQLITE_BUSY_SNAPSHOT`), or is still making past the busy timeout
(`SQLITE_BUSY`). In Postgres a unique violation aborts the transaction, so the caller ends it and
tries again in a fresh one.

`verify_claim` is an `UPDATE` assigning the token its own value: Postgres re-checks the `WHERE` of a
waiting writer, so a requeue racing a verification either waits for it or makes it fail. On SQLite it fails
with `VerifyClaimError::ConcurrentWrite` for the same two errors as a claim, when the transaction had read
something first, as the planning of an operation job does. The step is then redone as
[interrupted](#6-running-a-task).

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
| A priority on entries | Nothing sets one, and levels or fairness between accounts are not designed. Adding a column with them is cheap |
| One wakeup channel for every kind | Every change would wake every kind's workers for a claim query that finds nothing |

---

## 5. Worker runtime

A **task worker** runs the queue entries of one kind (`TaskWorker`, with the kind and its agent's
name as associated constants). Each worker gets an agent of its own, the generic
`TaskWorkerAgent<W>`, registered once per worker as a `BackgroundAgent`
([background-agents.md](background-agents.md)), so the agent host restarts a failing kind alone.
A worker gets its task as a `TaskExecution` ([§6](#6-running-a-task)), through which every change to the
task and its claim is made. The agent makes the changes the worker did not:

| Moment | Agent |
| --- | --- |
| A claim | `TaskQueueService::claim_next`, which claims the entry and records the task as running, in one transaction. A task whose deletion was requested is refused: the claim rolls back, and the controller cancels the task |
| `execute` returns `Finished`, or `ClaimLost` | Nothing: the claim has ended |
| `execute` returns `ShutDown` | `release_on_shutdown` |
| `execute` returns an error | `fail`: an answer, not a crash |
| `execute` panics | Caught in the execution's task, then `reschedule_after_crash` |
| The agent starts | `reschedule_after_crash` for every claim of the kind, once the previous run's executions have ended |

**The loop.** While a slot is free (`backgroundAgents.taskWorkers.concurrency`, overridden per kind
by `concurrencyByKind`), the agent claims, and runs each claimed task in an async task of its own. An
entry that is refused, lost to another claimer or whose task fails to start goes on a skip list, which
the next wakeup clears, so that the agent moves on to other candidates without retrying it in a
loop. A shutdown stops the claiming before the next claim. Then the agent waits for whichever comes
first:

- an execution ending, whose claim it ends if the worker did not;
- a queue wakeup of its kind ([§4](#wakeups)), or the fallback timeout;
- a shutdown.

One wakeup wait lasts across the executions ending meanwhile, so that frequent completions neither
push its timeout back nor drop a signal. It is served before them, so that completions always ready
cannot starve it. It runs with every slot busy too, keeping the heartbeat and the queue metrics going.

**Executions end with their run.** The executions' tasks outlive one run of the agent. When a run
ends early, by an error, a panic or the host's abort after the shutdown bound, they are cancelled
and aborted with it, and the next run waits until they have ended before it hands the claims of
its kind back. One process runs every worker, so no claim belongs to an execution
elsewhere, and no lease or reaper is needed. A graceful shutdown cancels the executions instead and
waits for them, giving their claims back. The runtime waits only for an execution's own future. Work
handed to another thread, as with `spawn_blocking`, outlives an abort of that future and runs next to
the attempt that replaces it, so it may only read, or write files of its own attempt.

**Interrupted changes.** When another writer changed the task during a change above, its transaction
is rolled back. A claim is made again at once; a claim's end is redone up to 10 times
(`ConflictRetry`).

**Failures of the runtime.** A failed claim transaction, or a failed read of the queue's statistics,
leaves no claim behind: the agent logs it, counts it (`task_worker_loop_errors_total`) and tries
again at its next wakeup, keeping its executions. After a task that fails to start it goes on with the
other entries, so one that can never start does not stop its kind. A claim that cannot be ended
stays on its entry, so the failure ends the run: the host restarts the
agent, and the restart's abandoned pass recovers the claims the run left, its healthy executions'
included, at the cost of a reschedule attempt each.

| Detail | Rule |
| --- | --- |
| Served kinds | `TaskWorkerRegistry`: one kind per registered worker, read by admission. Every process registers the workers, a CLI command included, though only the API server hosts their agents, so both admit the same kinds. Two workers of one kind are a misconfiguration |
| `worker_id` | `{process}/{kind}/{slot}`, `process` generated once per process; a label, never compared |
| Metrics | [metrics.md](metrics.md#task-workers) |

### Whom a task runs as

A worker resolves its work from the catalog of the execution (`TaskExecution::catalog`), which holds the principal the
task runs as. The changes of the task itself are the node's: they use the catalog of the agent
([identity.md](identity.md#background-work-runs-as-the-node)). A task that someone applies always runs as in `Enforce`:
its creator may not lend it the node's permissions. For the tasks that the node creates, such as those of flows,
`backgroundAgents.taskWorkers.executionIdentity` selects the principal:

| Mode | The work runs as | What the task's identity is denied |
| --- | --- | --- |
| `Enforce` (default) | the `TaskExecutionIdentity` recorded at admission | fails the task, and is logged and counted |
| `LogOnly` | the node | is logged and counted, and the task runs on |

- **One place sees every check.** Jobs ask `DatasetOperationGuard`, which reports denials to the `DatasetOperationAuditor`
  of its catalog, if there is one. Only executions register one (`TaskDatasetOperationAuditor`). In `LogOnly` it names the
  task's identity, and the guard repeats each check for that identity.
- **Every run authorizes anew,** also one that continues a saved plan. A right lost while the task waited is noticed.
- **The log tells a hidden dataset from a missing one**; the task does not: both end it with
  [`ExecutionDenied`](#dataset-operations).
- **`Probe` uses no dataset,** so nothing is checked for it. `WebhookDelivery` runs no dataset operation; one that a
  user applied [checks `Maintain` itself](#webhookdelivery).
- A task whose identity cannot be read does not start, as any other that [fails to start](#5-worker-runtime).

### Rejected approaches

| Approach | Why |
| --- | --- |
| Pausing the kind after a refused claim until the next wakeup | Every other entry of the kind would wait for the fallback timeout, as a refused entry's removal does not always signal its kind |
| Logging a failure to end a claim and running on | The entry stays claimed and holds back its key until the process restarts |
| Ending the run on any failure of the loop | A database blip would abort every healthy execution and charge each a reschedule attempt, though a failed claim or read leaves nothing to recover |
| Hiding the tasks from the runtime behind an interface of claim hooks | It had one implementation, in the same crate, and left every worker to load its task and handle a lost claim itself |
| A supervisor of the workers' own | The agent host already restarts agents with backoff and isolates panics |

---

## 6. Running a task

`TaskExecution` is the run of a claimed task, from its claim to the end of the claim. A worker does
the work through it, and the agent ends the claim when the worker did not
([§5](#5-worker-runtime)). Each method that writes changes the queue entry and the task through
`TaskQueueService`, in one transaction: its own, or the caller's for the methods ending in `_in`.

**For the worker:**

| Method | Use |
| --- | --- |
| `save_conditions` | Records a plan or progress. Its result says whether cancellation was requested |
| `finish` | The outcome, the end of the claim and the deletion request. `OnCancellation` says what a cancellation requested by then does: `Cancel` ends the task as cancelled, `Finish` is for work that can no longer be taken back. The periodic check alone would leave a gap before the finish |
| `save_conditions_in`, `finish_in` | The same in a transaction that also holds changes of the operation, such as a dataset's new `HEAD`: both are kept or lost together. With `OnCancellation::Cancel`, `finish_in` writes nothing when cancellation was requested; the caller rolls back and calls `cancel` |
| `redo_interrupted` | Runs a transaction that calls the `_in` methods again when another writer interrupted it, as the guards below describe |
| `cancel` | `finish` with `Cancelled` |
| `run_until_stopped` | Runs long work until it ends, the agent shuts down or cancellation is requested. A requested cancellation cancels the task. A shutdown or cancellation is recorded as the span's outcome and returned as the end the worker returns |
| `run_until_shutdown` | The same for work that a cancellation must not cut short, such as sending a webhook |
| `cancellation_requested` | The future `run_until_stopped` races; it reads the task every 5 seconds |
| `attempt_id` | The identity an attempt stages its output under, so that a retry never uses what an abandoned attempt left |

**For the agent:**

| Method | Effect | When deletion was requested |
| --- | --- | --- |
| `fail` | `Finished` with a recoverable `Failed` saying "Internal error", without a typed `error`. The details go only to the agent's log, at error level, and to the `errored` count of its metric | `Finished` with `Cancelled`; the log and the metric still have the error |
| `reschedule_after_crash` | Back to `Queued`, counting a reschedule attempt. Once `backgroundAgents.taskWorkers.maxRescheduleAttempts` were counted, `Finished` with a recoverable `Failed`, whose `error` is `ExecutionAttemptsExhausted`. A panic's message is only logged | `Finished` with `Cancelled` |
| `release_on_shutdown` | Back to `Queued`, not counted | `Finished` with `Cancelled` |

A task requeued keeps its place. Nothing here waits before a retry: that is left to whoever
scheduled the task. The agent finding the claim gone changes nothing, since a worker may finish its
task and then panic: what it recorded stands.

**Two guards protect every write:**

- The **claim token** stops an execution that lost its claim: the write fails with `ClaimLost`, and the
  worker stops at once. The check locks the entry until the transaction ends.
- The **status generation** detects a writer racing this transaction, such as a deletion request. The
  transaction is rolled back and redone, up to 10 times. The `_in` methods report
  `TaskQueueError::Interrupted` instead, and redoing the transaction is up to the caller, with
  `redo_interrupted` if the transaction can be repeated alone.

**Lock order.** A transaction changes a queue entry that others can see before its task. A claim can
only lock them in that order, and the opposite one deadlocks with it on Postgres.

**Cancelling a running task** is its deletion. `run_until_stopped` cancels the task itself.
A worker that notices it at a write calls `cancel`, or finishes normally when its changes can no
longer be taken back. Either way the controller then completes the deletion ([§3](#3-task-controller)).

**Adding a worker:**

1. Implement `TaskWorker` with the kind's queue name (`TaskResourceSpec::task_kind`). Run long work
   through `run_until_stopped`, and end with `finish` or `cancel`.
   `ProbeTaskWorker` is the smallest example.
2. Return `Finished` after ending the claim and `ShutDown` on a shutdown. Pass on the errors of
   `TaskExecution`, `ClaimLost` included.
3. For an operation of a dataset, implement `JobTaskWorker` as well ([below](#dataset-operations)): it needs only a
   run of the job with `TaskJobHooks`, which saves the plan and finishes the task in the job's own
   transactions, and the outcomes of a job that committed nothing. `TransformTaskWorker` is the example.
4. Add the worker, its `TaskWorkerAgent` and the kind's plug-in (`TypedTaskKindSpec<K>` over a
   `TypedTaskKind`) to the `register_worker_dependencies` of its crate. Apply then accepts the kind and
   admission queues it, in CLI commands too.
5. For a Kamu kind, put its stored and input documents in the crate's `schemas/tasks/v1alpha1/`,
   name them in `TypedTaskKind::DOCUMENTS`, and run `make resources` to add it to the generated
   `TaskSpec` and `TaskSpecInput`.

`Transform`, `PollingIngest`, `Compaction`, `ResetToMetadata`, `Reset`, `Verify`, `SyncFrom`, `SyncTo`,
`WebhookDelivery` and `Probe` are the kinds with a worker.

### Dataset operations

The worker of a dataset operation runs the operation's [job](dataset-operations.md#1-components), whose
transactions the task joins (`JobTaskWorker`), except for [`Verify`](#verify), which commits nothing:

| The job | The task |
| --- | --- |
| Plans | Saves the plan as `TaskPlan` in the same transaction |
| Executes: runs an engine, downloads, merges data | Nothing. A cancellation, a shutdown or an abort by the agent drops the run, which stops the work. The agent aborts a run before its claim is given to another |
| Moves `HEAD` | Finishes as `Success` with its result in the same transaction: both happen or neither |

When another writer changed the task meanwhile, such as its labels, an interrupted commit is redone by the
[job](dataset-operations.md#1-components), and a job interrupted while planning is run again by the worker, as is a
[`Reset`](#reset), which has one transaction only. Each has at most 3 tries in all. Each run has an operation ID of
its own, so it never uses the files of an earlier one.

An operation with nothing to do ends as `NoOp`. Failures that all of them share:

| Failure | `error` | Recoverable |
| --- | --- | --- |
| Another writer moved `HEAD` during the task | `HeadMoved`, with the expected and the found head | yes |
| The dataset, or an input, does not exist, or the [identity of the task](#whom-a-task-runs-as) may not use it: the same for both | `ExecutionDenied`, with the DID of that dataset | no |

A message is a fixed sentence: the job's error may show what a reader of the task must not see, such as the
names of inputs or a secret inside a URL. The details, such as an engine's message about an invalid query, go
to the log.

### Transform

`TransformTaskWorker` runs one transform of a derivative through `TransformJob`. A later attempt
[rebuilds the saved plan](derived-dataset-transform.md#45-rebuilding-a-stored-plan), a `TransformPlan`, so it
processes the same input. The result is a `TransformResult`. An input that was never pulled is a `NoOp` too.

| Failure | `error` | Recoverable |
| --- | --- | --- |
| An input was compacted or reset | `InputDatasetCompacted`, with the DID of the input | no |
| The engine failed or could not start, the output does not fit the schema, the transform is missing or its inputs changed | — | as the job's error says |

### PollingIngest

`PollingIngestTaskWorker` runs one iteration of a [polling ingest](polling-ingest.md) through
`PollingIngestJob`. The result, a `PollingIngestResult`, says with `hasMore` whether the source has more data;
another task has to fetch it. `fetchUncacheable` and `targetRecordsPerSlice` of the spec are the
[options](polling-ingest.md#8-entry-points) of the ingest.

The saved plan, a `PollingIngestPlan`, shows what the iteration started from. A later attempt plans again at the
current head, and skips the download if a [savepoint](polling-ingest.md#6-savepoints) on the same node still
fits.

| Failure | Recoverable |
| --- | --- |
| The dataset does not define a polling source | no |
| An environment variable or a template value is missing or invalid; the message names it, never its value | no |
| Any other failure to fetch, prepare, read or write the data | as the job's error says |

Limits:

- A task that stops after reading MQTT messages and before its commit loses them
  ([polling-ingest.md](polling-ingest.md#behaviour-by-design)).
- The saved plan leaves out a source state over 8 KiB, which a container can write, to stay within the
  [limit](#2-task-resource) of `TaskPlan`. The fetch still uses it.

### Compaction and ResetToMetadata

`CompactionTaskWorker` and `ResetToMetadataTaskWorker` both run `CompactionJob`, with other options:

| | `Compaction` | `ResetToMetadata` |
| --- | --- | --- |
| What it does | [Merges the data](dataset-hard-compaction.md) of a root dataset into fewer files | [Drops the data](dataset-reset.md#6-reset-to-metadata) of a dataset of any kind |
| Options | `maxSliceSize` and `maxSliceRecords` of the spec, else the planner's defaults | none |
| Result | `CompactionResult` | `ResetToMetadataResult` |

Both results have the head and the number of blocks before and after. The saved plan of either, a
`CompactionPlan`, shows the head the job started from and how far it shortens the chain. A later attempt plans
again at the current head, and merges again: it reuses no files of an earlier one.

| Failure | Recoverable |
| --- | --- |
| A `Compaction` of a derivative | no |
| The merge failed | yes, as "Internal error"; the details are in the log |

The blocks and files of an attempt that did not commit stay in the dataset's storage,
[unreferenced](dataset-hard-compaction.md#7-storage).

### Reset

`ResetTaskWorker` moves `HEAD` of a dataset of any kind [to another block](dataset-reset.md#5-reset-to-a-block)
through `ResetJob`. The job plans and commits in one transaction, so there is no saved plan.

| Field of the spec | Meaning | Default |
| --- | --- | --- |
| `newBlockHash` | The block to move `HEAD` to: any stored one, also outside the history of `HEAD` | the `Seed` |
| `oldBlockHash` | The head that the dataset must be at | not checked |
| `ref` | The reference to move. Apply refuses any other than `head` | `head` |

The result is a `ResetResult` with the head before and after. The task ends as `NoOp` if `HEAD` is at the new block
already, unless `oldBlockHash` names another head: that check comes first.

| Failure | `error` | Recoverable |
| --- | --- | --- |
| The dataset is not at `oldBlockHash` | `HeadMoved` | no: the spec names the head, so a retry fails the same way |
| The dataset does not store the new block | `ResetHeadNotFound`, with its hash | no |

### Verify

`VerifyTaskWorker` checks a dataset of any kind through `VerifyJob`, the job of `kamu verify`:

1. **Integrity**, always: the blocks form a valid chain, and every data file and checkpoint is stored and matches its
   block.
2. **Replay**, of a derivative with `replayTransform: true`: each transform in its history
   [runs again](derived-dataset-transform.md#6-entry-points) and must give the recorded result. Without the field there
   is no replay, unlike in `kamu verify`.

It verifies the chain up to the head it finds when it starts, and changes nothing. So it has no
[concurrency key](#4-task-queue): writers of the dataset do not wait for it, nor it for them. It saves no plan, and an
attempt after a restart verifies the head of that moment from the beginning.

The result is a `VerifyResult` with the verified head, and whether transforms were replayed: never for a root,
nor for a derivative whose transform never ran.

| Failure | `error` | Recoverable |
| --- | --- | --- |
| The dataset is inconsistent | `VerificationFailed`, with the problem and the hash of the block that has it | no |
| The history of an input lacks blocks that a transform read | `InputDatasetCompacted`, with the DID of the input | no |
| An input has no data yet | — | yes |
| A block names an input that its transform does not have | — | no |
| The engine failed or could not start | — | as the engine's error says |

Running it takes `Read` on the target and, for a replay, on every input of the replayed transforms, also of transforms
replaced since. Creating it takes `Maintain`, as [any task of a dataset](#2-task-resource).

A verify [flow](flow-system.md#mutations) creates one too. It is only started by hand, without a schedule or a
reactive trigger.

### SyncFrom

`SyncFromTaskWorker` pulls a remote dataset into an existing local one through `SyncFromJob`, the job of
`kamu pull`. With `force: true` the pull replaces a local history that has diverged. The saved plan, a
`SyncFromPlan`, shows the head the commit expects; a later attempt pulls into the dataset as it is by then. The
result is a `SyncResult` with the head before and after, and the blocks and records the pull added. A remote with
nothing new ends the task as `NoOp`.

Before each run, the worker checks the source again (`SyncEndpointRules`), as the identity of the task may have lost
the administrator role since apply, and reads the values that `auth` names as that identity (`SyncTaskEndpoint`).
Without `auth`, the credentials depend on who created the task:

| Created by | The task | Uses |
| --- | --- | --- |
| The node | A pull, such as for a flow | What the node has access to: its stored access tokens, its cloud credentials, its disk and IPFS |
| A user | One running as an administrator | What the node has access to, as above |
| The node | A push, such as for a flow: anyone who maintains the dataset may start that flow | No credentials |
| A user | One running as anyone else | No credentials |

Unless the node created a pull, or the identity is an administrator, the remote and every server it sends the
transfer to must be at a public address ([dataset-sync.md](dataset-sync.md#credentials-and-addresses)). Such a refusal
fails the task as a broken rule of apply.

Besides the [shared failures](#dataset-operations), where `ExecutionDenied` stands for a local refusal of the target
or of an input that the pulled blocks activate:

| Failure | Recoverable |
| --- | --- |
| The source breaks a rule of apply; the message gives the rule | no |
| A set that `auth` names is gone or lacks the value, or the identity may not use it | no |
| A value cannot be sent in an HTTP header | no |
| The remote refused access | no |
| The remote dataset does not exist, the histories diverged, the local dataset is ahead, the remote is another dataset or is corrupted: each with a message of its own | no |
| The URL is of a kind the node cannot pull from | no |
| The network and any other failure, as "The sync with the remote failed": recoverable unless the sync itself cannot succeed on a retry, such as a name taken by another dataset or a seed block it would overwrite (`SyncError::is_recoverable`) | mostly |

### SyncTo

`SyncToTaskWorker` pushes a local dataset to a remote one through `SyncToJob`, the job of `kamu push`, with the
endpoint and its credentials checked and read as for a [`SyncFrom`](#syncfrom). A push the node created for a flow
runs as the dataset's owner, so it may reach any address only when the owner is an administrator. `force` lets the
push replace a remote history that has diverged, and `createIfNotExists`, `true` unless set, lets it create the remote
dataset.

The saved plan, a `SyncToPlan`, holds the head it pushes and the remote head it replaces, and a later attempt
[follows it](dataset-sync.md#push-to-a-remote): it pushes the same head, takes a remote already at that head for its
own success, and fails if the remote moved anywhere else. The result is a `SyncResult`, recorded once the remote has
committed; a remote at the head already ends the task as `NoOp`.

A push cannot be taken back, so a success stands although cancellation was requested meanwhile
(`JobTaskWorker::on_cancellation`). Cancellation drops a transfer in progress; one that the remote commits at that
very moment is recorded as cancelled, although it arrived.

Its failures are those of a `SyncFrom`, seen from the other side: the remote dataset moved, or is ahead, or the local
one is corrupted. The remote may not say which heads it saw when it moved; the failure then has no `HeadMoved`.

### WebhookDelivery

`WebhookDeliveryTaskWorker` sends one event to the receiver of a webhook subscription. It is not a dataset
operation: a request that has left the node cannot be rolled back, so no transaction covers it. The steps of a
delivery, its headers and what a receiver can rely on are in [webhooks.md](webhooks.md#6-delivery).

```mermaid
sequenceDiagram
    participant W as Worker
    participant DB as Database
    participant R as Receiver

    rect rgba(100, 150, 255, 0.15)
    W->>DB: count the attempt, store the signed request
    end
    W->>R: send
    R-->>W: status
    rect rgba(100, 150, 255, 0.15)
    W->>DB: finish the task, store the response and the watermark
    end
```

- **Target.** The dataset of the subscription. It decides the [account, and who creates and sees the
  task](#2-task-resource). Whoever maintains the dataset also manages its subscriptions, so they may apply a delivery,
  with a payload of their own.
- **Lost `Maintain`.** The node signs that payload with the subscription's secret, so before each attempt of a
  delivery it did not create, the worker checks that the task's identity still maintains the target. If not, nothing
  is sent and the task fails, not recoverably, with [`ExecutionDenied`](#dataset-operations). A delivery the node
  created is not checked.
- **Order.** The [concurrency key](#4-task-queue) is the subscription, so its deliveries go out one at a time.
- **Attempts.** `WebhookDeliveryProgress` counts them. The delivery ID is the task's ID, so an attempt after a
  crash or a shutdown repeats the ID with the next number.
- **Nothing to send.** If the subscription is removed, not enabled, or no longer takes the event type, the task
  ends as `NoOp`. So does one whose target is not the subscription's dataset: otherwise the maintainer of any
  dataset could have an event signed for the subscriptions of another.
- **Watermark.** Recorded only for a delivery that the node created: the deliver flow goes on from it, so a delivery that
  someone applies does not move it. A manifest cannot name one; only the stored form, which the deliver flow builds, has
  the field.
- **Cancellation** does not interrupt a send, which takes at most `webhooks.deliveryTimeout`: the task records
  how it really ended. A shutdown does interrupt it, and the event is sent again.

The result is a `WebhookDeliveryResult`. A failure is recoverable, and its `error` is a `WebhookDeliveryFailed`
with the reason: `FailedToConnect`, `ConnectionTimeout`, or `UnsuccessfulResponse` with the status. The
receiver's URL appears nowhere in the task, as it can contain a token.

**Retries.** `retryPolicy` of the spec, the same field as ODF's `WebhookCall` has, makes the worker send
again within the task:

| Field | Meaning | Default |
| --- | --- | --- |
| `maxAttempts` | How many failed sends end the task, the first included. One cut off by a crash or a shutdown does not count | 1 |
| `minDelay` | The delay before the first retry | none |
| `backoff` | How the delay grows: `Linear` or `Exponential` | constant |

While it waits the task stays `Running`, holding a worker slot and the later deliveries of its subscription, so
the policy is meant for seconds: apply refuses more than 10 attempts, or more than 60 seconds between them in total
(`WebhookRetrySchedule`). Deliver flows leave it unset and retry with
[their own policy](flow-system.md#webhook-delivery), which may wait for hours.

A delay is kept in memory only. After a restart the next attempt is sent at once, possibly sooner than
`minDelay` after the failure.

### Rejected approaches

| Approach | Why |
| --- | --- |
| Noticing cancellation only at the worker's next write | A long engine run or fetch writes nothing for a long time, and would run to its end |
| Failing a write to a claimed task on a concurrent change of it | An edited label would end the agent's run and charge every healthy execution a reschedule attempt |
| Delaying a requeue after a crash | The queue holds only work that may run at once; a delayed retry belongs to the flow |

---

## 7. File/crate reference map

| Concern | Path |
| --- | --- |
| Spec forms, `TaskKindSpec`, `TypedTaskKind`, `Probe`, conditions, payloads, status rules, list columns | `src/domain/task-system/domain/src/resources/task/` |
| Schema documents | `schemas/tasks/v1alpha1/` of `src/domain/task-system/`, `src/adapter/task-dataset/` and `src/adapter/task-webhook/`; the generated `TaskSpec` and `TaskSpecInput` in `resources/schemas/tasks/` |
| `TaskQueueRepository`, `TaskWorkerWakeupSource` | `src/domain/task-system/domain/src/repos/` |
| Queue entry and its row | `src/domain/task-system/domain/src/entities/task_queue/` |
| Queue values (`TaskKind`, `ConcurrencyKey`, `ClaimToken`, …) | `src/domain/task-system/domain/src/values/` |
| `TaskWorkerDescriptor`, `TaskWorkersConfig` | `src/domain/task-system/domain/src/workers/` |
| Pre-apply, `TaskKindRegistry`, `TypedTaskKindSpec`, placement, guard | `src/domain/task-system/services/src/resources/task/` |
| Condition schemas | `src/domain/task-system/services/src/resource_extension_schemas/` |
| `TaskController` | `src/domain/task-system/services/src/controllers/` |
| `TaskQueueService` | `src/domain/task-system/services/src/services/` |
| `TaskWorker`, `TaskExecution`, `TaskWorkerAgent`, its slots and metrics, `TaskWorkerRegistry`, `TaskJobHooks`, `JobTaskWorker`, `ProbeTaskWorker` | `src/domain/task-system/services/src/workers/` |
| Plug-ins of the dataset kinds | `src/adapter/task-dataset/src/task_kinds/` |
| `SyncEndpointRules`, `SyncAddressConfig`, `SyncEndpointResolver` and its implementation | `src/adapter/task-dataset/src/sync/` |
| Workers of dataset tasks and their payloads: `TransformTaskWorker`, `PollingIngestTaskWorker`, `CompactionTaskWorker`, `ResetToMetadataTaskWorker`, `ResetTaskWorker`, `VerifyTaskWorker`, `SyncFromTaskWorker` and `SyncToTaskWorker` with `SyncTaskEndpoint` and `SyncTaskError` | `src/adapter/task-dataset/src/{workers,sync,task_payloads}/` |
| Plug-in, `WebhookRetrySchedule`, the `WebhookDeliveryProgress` condition and its schema, worker and payloads of webhook deliveries | `src/adapter/task-webhook/src/{task_kinds,task_conditions,resource_extension_schemas,workers,task_payloads}/` |
| Queue and wakeup source per backend | `src/infra/task-system/{inmem,postgres,sqlite}/src/` |
| Queue and wakeup test suites | `src/infra/task-system/repo-tests/src/{task_queue_repository,task_worker_wakeup_source}_test_suite.rs` |
| Test harness; tests, in the folders of the code they cover | `src/domain/task-system/services/src/testing/`; `src/domain/task-system/services/tests/tests/` |
| Queue tables | `migrations/{postgres,sqlite}/*_task_queue.sql` |
| App wiring | `src/app/cli/src/app.rs`, `src/app/cli/src/database.rs` |
