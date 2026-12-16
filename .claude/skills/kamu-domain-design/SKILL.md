---
name: kamu-domain-design
description: Component roles (use case, service, job, controller, agent …) with their names and folders, domain modeling, aggregates and what services return, outbox, repository, view construction, event modeling, and error-handling guidance for Kamu CLI. Use when adding, naming or placing a component, when deciding whether an operation needs a use case, when designing domain services, what a service takes and returns (state, not aggregates), resource views, outbox events, domain errors, event payloads, or repository/service responsibility boundaries.
---

# Kamu Domain Design

Use this skill for domain-level decisions that are not specific to a storage engine or API adapter.

## Component roles

A component of a domain (`src/domain/`) has exactly one of these roles, unless it implements another
component's extension point ([Names](#names)). The role decides what it may do, how its name ends and
where it lives.

| Role | Owns | Does not | Suffix | Folder |
|---|---|---|---|---|
| Use case | One operation a user or another context asks for: authorizes it, orders the calls, posts the messages about it | Hold rules another use case needs; get called by a service | `…UseCase` | `use_cases/` |
| Job | One long operation on one target, run by a command and a background task alike: owns its transactions, authorizes itself | Plan over many targets: that is a use case | `…Job` | `jobs/`, `dataset_jobs/` |
| Housekeeping job | Removes data nobody needs any more, such as resources past their retention: picks what is due and removes it in batches, each its own transaction and safe beside another runner | Serve a user's request | `…Job`, implementing `HousekeepingJob` | Beside what it removes, as `retention/` |
| Planner | Decides what an operation will do | Write | `…Planner` | Beside its job, else `services/` |
| Executor | Carries out a plan | Decide what to do | `…Executor` | Beside its job, else `services/` |
| Service | The rules and writes of one concept, for use cases, agents and controllers | Authorize a user, unless that is its concept | `…Service` | `services/` |
| Query service | Reads for use cases and adapters | Write, lock, allocate | `…QueryService` | `services/` |
| Repository, event store | Storage of one aggregate or projection | Decide business rules | `…Repository`, `…EventStore` | `repos/` |
| Projector | Keeps a projection up to date with the events of its source | Change the source | `…Projector` | `services/` |
| Controller | Moves the resources of one type to their desired state; decides what is due | Write status where a service owns that write | `…Controller` | `controllers/` |
| Reconciler | What a simple controller runs for one resource type: reconcile and clean up | Write status, open transactions | `…Reconciler` | `reconcilers/` |
| Agent, worker | Work in the background; a worker does one unit of its agent's work | | `…Agent`, `…Worker` | `agents/`, `workers/` |
| Message consumer | Reacts to the messages of another component | | `…MessageConsumer` | `message_handlers/` |
| Guard, checker | Says whether a principal may do something | Change anything | `…Guard`, `…Checker` | `services/`, its trait in `access/` |
| Resolver | Turns a reference into what it names | Write | `…Resolver` | `services/` |
| Provider | Supplies a value or a capability that has several sources, such as a login method | | `…Provider` | `services/` |
| Registry, factory, dispatcher | Finds, builds or calls a component by key | Do the work of what it finds | `…Registry`, `…Factory`, `…Dispatcher` | Beside what it finds |
| Metrics | The metrics of one component | Decide anything | `…Metrics` | Beside that component |

A [helper](../kamu-dill-di/SKILL.md#helpers-are-never-components) is not a component, so it has no row:
it is named `…Helper` and lives in `utils/` or beside its callers.

### Who calls whom

- **One entry point per operation.** An operation a user or another context asks for has one component
  that authorizes it: a use case or a job. What controllers, agents and workers do is internal work and
  gets no use case: "admit a task" and "finish a task" are service methods.
- **Adapters** (GraphQL, REST, the CLI) call an entry point for every write and for every read that checks
  access. Other reads may go to a query service. An adapter translates references, inputs, results and
  errors. Whatever a second adapter would have to repeat belongs behind the entry point: access checks,
  scopes, limits.
- **The outbox message** about an operation is posted by its use case. A service posts the message about its
  own write when the write has several callers, as flow triggers and access tokens do.

### Names

- **Name the responsibility, not the mechanism or the moment:** `TaskQueueService`, not
  `TaskQueueTransitions`. Words that only say how or when something runs are `Transitions`, `Step`,
  `Layer`, `Primitives`.
- **A type that opens transactions or holds a catalog does not read as an entity or a value.** `ClaimedTask`
  reads as data; `TaskExecution` says that it runs something.
- **An implementation of another component's extension point** is named after the trait it implements:
  `TaskResourceOperationGuard` implements `ResourceOperationGuard`, `SecretSetSpecPreApply` implements
  `ResourceSpecPreApply`. Its folder is in [Placement](#placement).
- **A type that is not a component** names a thing of the domain. Before adding an `…Outcome`, `…Result`,
  `…Decision` or `…Execution`, list the ones the same operation already has: a second word for the same
  fact sends every reader looking for the difference.
- A new role needs the user's approval and a row in the table.

### Placement

- `use_cases/` holds use cases and their errors only. The trait is in the domain crate, the
  implementation in the services crate as `<trait>_impl.rs`.
- What a resource type plugs into the resources framework:

  | Plug-in | Folder |
  |---|---|
  | Reconciler | `reconcilers/` |
  | Condition, label and annotation schemas | `resource_extension_schemas/` |
  | Any other (pre-apply, spec view, placement, operation guard), in a crate with several resource types | A folder per extension point with a file per type: `spec_pre_apply/secret_set.rs` |
  | Any other, in a crate with one resource type | `resources/<type>/`, as the `Task` ones |

- A services crate with more than a few components uses the folders of the table. The crate root
  holds `lib.rs` and `dependencies.rs`.

## Outbox

Mechanics (wiring new messages and consumers, consumption modes, ordering) are in
`docs/internal/outbox.md`; this section covers design choices only.

- For outbox events that leave the bounded context, prefer snapshot-style payloads over incremental deltas.
- In resource change detection flows, optimize around the emission gate: did effective state change?
- After deciding to emit, re-query current state for the outgoing message.
- In tests with `MockOutbox`, hide message expectation setup in harness/helper methods instead of inline closures in each test.

## Bounded Contexts and Foreign Keys

### 1. Cross-Context Foreign Key Rules

- Never use database foreign keys to reference tables that belong to a different bounded context (e.g., `dataset_entries` from the datasets domain referenced by a configuration or flow table). Such FKs create hard schema coupling that blocks future service splits.
- Foreign keys that stay within the same bounded context (e.g., configuration projections referencing `resources`) are fine and should be kept.

### 2. Asynchronous Cleanup Pattern

- For cross-context references, implement asynchronous cleanup instead of foreign keys.
- Subscribe to the relevant lifecycle outbox message (e.g., `DatasetLifecycleMessage::Deleted`) from a `MessageConsumerT` in the dependent bounded context's services layer.
- Perform the cleanup in a new transaction.

### 3. Cleanup Failure Handling

- If the cleanup transaction fails, return the error with full context: the consumer stops at that
  message instead of skipping it.
- The outbox has no automatic retries and no dead-letter queue; see
  [outbox failures](../../../docs/internal/outbox.md#54-failures) for what happens to a failing
  consumer.

### 4. Examples

- See `ConfigurationDatasetLifecycleMessageConsumer` and `FlowDatasetsEventBridge` as examples of the cross-context async deletion pattern.

## Repositories

- Keep repositories simple when possible.
- Prefer domain/service-level complex algorithms over repository-level algorithms unless the algorithm directly depends on storage-specific features (e.g., database-specific indexing, transaction isolation levels, bulk operations, or query optimization).
- Name lookup methods consistently:
    - `get_xxx` returns the thing or a not-found error.
    - `find_xxx` returns `Option<T>` and treats absence as non-error.

## Aggregates And Services

An event-sourced aggregate is loaded, changed and saved only inside the services crate of its
bounded context. The traits other code calls trade in IDs, inputs and state.

| Where | Rule | Precedent |
|---|---|---|
| A service or use case trait | Takes IDs and inputs; returns the state (`…State`, a view) or IDs, never the aggregate | `FlowRunService` returns `FlowState`, `ResourceLifecycleService<R>` returns `R::ResourceState` |
| A callback the context hands a resource to | Gets the state | `SimpleResourceReconciler::reconcile(&R::ResourceState)` |
| Loading | A method of the aggregate type over an injected event store, not a loader service ([`kamu-rust-style`](../kamu-rust-style/SKILL.md#types-methods-and-helpers)) | `Flow::load`, `EventSourcedResource::load` |
| Saving | Only the context's own services save; a persistence component they share stays internal to the services crate | `ResourcePersistenceService<R>` |

An aggregate's mutators are public so that its services can call them. A caller handed an
aggregate can change it past every check the service makes, and a reader cannot tell whether the
changed copy is ever saved; a state cannot be saved at all.

## Domain Values And Views

- Prefer placing value-construction logic on the value type itself.
- If code builds a view/domain value from other domain values and does not depend on infrastructure, add an inherent constructor or `From` impl on that value type.
- When converting owned domain state into views, prefer move-based decomposition over cloning.
- If trait APIs only expose borrowed accessors, consider adding an owned decomposition method such as `into_parts(self)`.

## Typed Values, JSON At The Boundary

- Domain and service code pass typed values. `serde_json::Value` belongs to storage, wire and
  manifest boundaries only: event payloads, GraphQL and REST input, user manifests.
- Parse once, where untrusted input arrives, and keep the typed result. Never deserialize a value
  only to check it and then pass the JSON on.
- A value that is already typed is valid by construction; do not validate it again downstream.
- Loading stored data applies no rule that may tighten later. Such rules belong where the data is
  written (`ResourceValidateSpec::validate`); checked on load, a new rule makes data already stored
  unreadable.
- Example: a condition is set as a typed value (`ResourceConditionsPatch::set(condition)`) and
  becomes JSON once, when the status event is stored.

## Event Modeling

- Prefer enums for event types when they improve type safety and clarity.
- Use descriptive event names.
- Implement serialization and deserialization traits for event enums used across boundaries.
- Keep event structures focused on the data they need to carry.
- Prefer separate structs for event data rather than large inline enum variants when it improves readability.
- Add comments only where usage or context is not obvious from names and types.

## Error Handling

- A variant exists only if some caller acts on it. Outcomes every caller handles the same way are one
  variant, with the difference in the message if a reader needs it. The same goes for error types:
  reuse the one whose variants fit rather than mapping it into a copy.
- Prefer operation-specific error types and keep impossible variants out of operation-specific APIs when practical.
- Reuse shared domain errors for repeated concepts such as resource not found, type mismatch, and load failures.
- When translation is structural only, implement `From` near the error type definition and keep service/use-case code at a higher level.
- Do not use catch-all match arms for error conversion; list variants explicitly (the general rule: `kamu-rust-style`, exhaustive matches).
- Prefer plain `InternalError` for generic infrastructure/read failures.
- Introduce named wrappers only when the distinction is meaningful at the boundary.
- Prefer `.int_err()` plus `.with_context(...)` over ad hoc `InternalError::new(format!(...))`.

## Rejected approaches

Do not re-propose these without new evidence.

| Approach | Why it was rejected |
|---|---|
| A public service returning the aggregate it changed | Hands callers the mutators the service exists to guard; return the state ([Aggregates And Services](#aggregates-and-services)). |
| Naming a service for how it is called (`ResourceLifecyclePrimitives`, "it joins the caller's transaction") | Every transactional component joins the caller's transaction; the name hid that it is the service owning the lifecycle transitions ([Names](#names)). |
| A use case for each step of a controller, agent or worker, "so that every write has one" | No user or other context asks for the step, so there is nothing to authorize; it is a service method ([Who calls whom](#who-calls-whom)). |
| Database foreign keys across bounded contexts | Couples schemas and blocks splitting contexts into services. Use lifecycle-message cleanup. |
| Modelling transactions (rollback) in every `*-inmem` repository | They are test-only; the fidelity gain does not justify the complexity. A few repositories have an opt-in emulation where a test needs rollback (AGENTS.md, "In-memory repositories review context"). |
| Catch-all `_ =>` arms in error conversions | A new variant then compiles silently into the wrong mapping. List variants explicitly. |
| Passing `serde_json::Value` between services and re-validating it in each layer | Resource conditions went typed DTO → JSON → registry decode → JSON string for a size check on every write; typing the patch removed all but the storage serialization. |
| A `validate(&Value) -> Result<()>` that discards the parsed value | Invites the caller to keep the JSON and parse again later; return the typed value instead. |

## What lives elsewhere

- Outbox mechanics, consumers, ordering: [`docs/internal/outbox.md`](../../../docs/internal/outbox.md).
- Repository implementations and SQL: `kamu-sqlx-database-work`; their test suites: `kamu-repository-tests`.
- DI scopes for services and repositories: `kamu-dill-di`.
- Opening and ending transactions, where they belong in an algorithm, the managers: [`docs/internal/database-transactions.md`](../../../docs/internal/database-transactions.md).
- Scaffolding a whole new context: `kamu-adding-a-bounded-context`.
