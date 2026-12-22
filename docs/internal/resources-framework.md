# Resources Framework — Architecture

> **Status:** prototype, under active development.
> This document describes the framework *as it stands today*. Type names, paths, and field lists
> below are drawn from source — when they drift, treat the source as canonical and update this page.

---

## Agent / newcomer quick-start

**One-paragraph mental model.** The resources framework is a generic, event-sourced,
Kubernetes-inspired subsystem for *declarative* management of arbitrary "resource types". A user
authors a **manifest** (`$schema` + `headers` + `spec`); the framework stores it as an event-sourced
aggregate, fills in server-owned headers (id, timestamps, `generation`) and an **initial**
server-owned `status`, then **asynchronously reconciles** it toward the desired state (the status
progresses `Pending → Reconciling → Ready`, or `Failed`/`Degraded`). Every type (today: `VariableSet`,
`SecretSet`, `Storage`, `Task`) implements a small set of traits and registers a **dispatcher** keyed
by its canonical schema URL.
All callers — the CLI and the GraphQL API — go through a single seam, the **`ResourceFacade`** trait,
which has an in-process implementation (`LocalResourceFacadeImpl`) and one that talks to a remote
server (`RemoteGraphqlResourceFacadeImpl`).

**Where to start reading, by intent:**

| You want to… | Start at |
| --- | --- |
| Know the rules I must not break | [§3 Invariants](#3-invariants) |
| Understand the core abstractions | [§5 Domain model](#5-domain-model-kamu-resources) |
| Know what a user types vs what the server generates | [Resource anatomy](resources-anatomy.md) |
| Understand storage, uniqueness, soft-delete | [§6 Persistence model](#6-persistence-model) |
| Understand account scoping & permissions | [§7 Account resolution & authorization](#7-account-resolution--authorization) |
| Trace an `apply` / reconcile end-to-end | [§13 Data flow](#13-data-flow-walkthroughs) |
| Understand how a resource is deleted and purged | [(c) Deletion](#c-deletion), [Purge](#purge) |
| Know how `--wait` and `--watch` follow resources | [(d) Waiting and watching](#d-waiting-and-watching) |
| Work on the `Task` type | [Task resources](task-resources.md) |
| Add a new resource type | [§14 Concrete types + recipe](#14-concrete-resource-types-kamu-configuration) |
| Find the file for X | [§16 Reference map](#16-filecrate-reference-map) |
| Filter by label (`-l`, wire, storage) | [Resource label filtering](resources-label-filtering.md) |
| Avoid common traps | [§17 Gotchas](#17-extension-points--gotchas) |

**Build & test:**

```bash
cargo build
cargo nextest run -E 'test(test_apply_resource_use_case)'
make clippy
```

> Build scope and SQLx mode follow [`AGENTS.md`](/AGENTS.md#hard-rules): whole-workspace builds,
> never override `SQLX_OFFLINE`, and `make sqlx-prepare` after changing SQL.

---

## Table of contents

**Companion pages:** [Resource anatomy](resources-anatomy.md) ·
[Resource label filtering](resources-label-filtering.md)

- [Resources Framework — Architecture](#resources-framework--architecture)
  - [Agent / newcomer quick-start](#agent--newcomer-quick-start)
  - [Table of contents](#table-of-contents)
  - [1. Purpose \& scope](#1-purpose--scope)
  - [2. Concept glossary](#2-concept-glossary)
  - [3. Invariants](#3-invariants)
  - [4. Layered architecture](#4-layered-architecture)
  - [5. Domain model (`kamu-resources`)](#5-domain-model-kamu-resources)
    - [Core traits](#core-traits)
    - [Preparing a spec](#preparing-a-spec)
    - [Spec changes](#spec-changes)
    - [Owner references](#owner-references)
    - [Events](#events)
    - [Creation provenance](#creation-provenance)
    - [Repository](#repository)
    - [Dispatchers](#dispatchers)
    - [Use-case traits](#use-case-traits)
    - [5a. Resource anatomy — input vs auto-generated](#5a-resource-anatomy--input-vs-auto-generated)
  - [6. Persistence model](#6-persistence-model)
    - [Retention](#retention)
    - [Purge](#purge)
  - [7. Account resolution \& authorization](#7-account-resolution--authorization)
    - [Per-type guard and placement](#per-type-guard-and-placement)
  - [8. Rename \& conflict rules](#8-rename--conflict-rules)
    - [Generated names](#generated-names)
  - [9. Services (`kamu-resources-services`)](#9-services-kamu-resources-services)
  - [10. Facade (`kamu-resources-facade`)](#10-facade-kamu-resources-facade)
  - [11. GraphQL API](#11-graphql-api)
  - [12. CLI](#12-cli)
    - [CLI semantics matrix](#cli-semantics-matrix)
  - [13. Data flow walkthroughs](#13-data-flow-walkthroughs)
    - [(a) `kamu apply -f manifest.yaml`](#a-kamu-apply--f-manifestyaml)
    - [Canonical manifest documents](#canonical-manifest-documents)
    - [(b) Reconciliation](#b-reconciliation)
    - [(c) Deletion](#c-deletion)
    - [(d) Waiting and watching](#d-waiting-and-watching)
    - [Outbox connections](#outbox-connections)
    - [How reconciliation is scheduled](#how-reconciliation-is-scheduled)
    - [Lifecycle state machine](#lifecycle-state-machine)
  - [14. Concrete resource types (`kamu-configuration`)](#14-concrete-resource-types-kamu-configuration)
    - [Legacy dataset association — the `legacy-config-target-dataset` label](#legacy-dataset-association--the-legacy-config-target-dataset-label)
    - [Secret handling invariant](#secret-handling-invariant)
    - [Recipe: how to add a new resource type](#recipe-how-to-add-a-new-resource-type)
    - [Recipe: driving a type with a resource controller](#recipe-driving-a-type-with-a-resource-controller)
  - [15. Tests](#15-tests)
    - [Testing policy — what belongs where](#testing-policy--what-belongs-where)
  - [16. File/crate reference map](#16-filecrate-reference-map)
  - [17. Extension points \& gotchas](#17-extension-points--gotchas)

---

## 1. Purpose & scope

The framework provides a uniform way to **declaratively manage** typed resources:

- **CRUD + reconcile** — `apply` (create/update), `get`, `list`, `delete` (selectors support `%`
  name patterns), plus a `reconcile` step (run by the type's controller, asynchronously — see
  [How reconciliation is scheduled](#how-reconciliation-is-scheduled)) that drives a resource toward
  its desired state.
- **ODF resource model** — every resource carries user-authored `headers` + `spec`. The server
  maintains the remaining headers — including `generation` (the desired-state revision, bumped on
  each spec/headers change) and `statusGeneration` (bumped on each status update) — and the
  generated ODF `status` with `phase`, optional `observedGeneration`/`observedAt`, optional
  `reconciledGeneration`/`reconciledAt`, and `conditions`. Reconciliation is needed until
  `reconciledGeneration` reaches `generation`.
- **Pluggable types** — the generic machinery is type-parameterized over a resource type `R`;
  concrete types plug in via traits + registered dispatchers keyed by canonical schema URL.
- **Local & remote symmetry** — the same operations run in-process or against a remote server behind
  one trait (`ResourceFacade`).
- **Event-sourced & transactional** — mutations are recorded as immutable events; lifecycle changes
  are announced on the transactional **outbox**.

**Not in scope here:** the supported / production-ready types today are `VariableSet` and `SecretSet`
(below). A third type, `Storage`, is already **registered** in the CLI catalog and wired through the
same machinery but is **incomplete / WIP** — see [§14](#14-concrete-resource-types-kamu-configuration).
Datasets and flows are **not** resources today, though bringing them under the framework is a
long-term goal. This page documents what exists now.

---

## 2. Concept glossary

| Term | Meaning |
| --- | --- |
| **Resource** | A single managed object instance of a given type, identified by a `ResourceID`. |
| **Schema** | The canonical resource-type identity URL, e.g. `.../config/v1alpha1/VariableSet`. Carried as a `TypeUri` (opaque identity); `ResourceSchemaId` is a parsed lens over it. Its last path segment is a `TypeName` (e.g. `VariableSet`). |
| **Type name** | Human-facing resource type label derived from the schema's last path segment (`TypeName`, e.g. `VariableSet`). `ResourceTypeCountSummary` and `ResourceNameNotFoundError` carry this value as `type_name`; `ResourceHandle` does not store it and instead derives it on demand via `ResourceSchemaId`/`resource_type_name()`. |
| **Selector name / alias** | A resource *type's* CLI/API lookup name used only to resolve raw selector input before dispatch: canonical (the schema `TypeName`, e.g. `VariableSet`, `SecretSet`) or an alias (e.g. `variablesets`, `vs`, `secretsets`, `ss`). Both are `ResourceSelectorName` values and live in selector-resolution structures (`ResourceTypeDescriptor`, `ResourcePresentationDefinition`, CLI selector services). Matching is case-insensitive and exact (no automatic singular/plural inflection) — every accepted spelling is explicitly registered. |
| **Resource type selector** | Raw user/API input identifying a *type* before resolution (`ResourceTypeSelectorRaw`; matches a selector name or alias). Distinct from **Selector**, which identifies an *instance*. |
| **Descriptor** | Schema (`TypeUri`) + selector name/aliases identifying a type for routing/presentation; domain type `ResourceTypeDescriptor`. Dispatchers are found in `dill` by the schema alone (`ResourceDispatcherMeta`). |
| **Manifest** | The user-authored wire document (`$schema`/`headers`/`spec`) in YAML or JSON. |
| **Spec** | The desired-state portion authored by the user; stored as `serde_json::Value`. |
| **Status** | Server-owned observed state (`ResourceStatus`), written only by the lifecycle service ([§9](#lifecycle-service)); see [Status fields](#status-fields). `generation` lives in **headers**, not status. |
| **Snapshot** | The persisted materialized form of a resource (`ResourceSnapshot`). |
| **Phase** | Lifecycle stage: `Pending`, `Reconciling`, `Ready`, `Degraded`, `Failed`, `Deleting`, `Deleted` (ODF `ResourcePhase`). Never written by a status writer: derived from the headers and the rest of the status. See [§13 state machine](#lifecycle-state-machine). |
| **Two-phase deletion** | Deleting a resource requests its deletion (`Deleting`); its main controller cleans up, then the deletion completes (`Deleted`). A resource being deleted gives up its name at once. See [(c) Deletion](#c-deletion). |
| **Condition** | A status signal keyed by a registered condition schema URI, set and removed one by one through [condition patches](#condition-patches). See [Status fields](#status-fields) for the built-in ones. |
| **generation / observedGeneration / reconciledGeneration** | `generation` bumps on each spec/headers change; `observedGeneration` is the last one a reconciliation started on, `reconciledGeneration` the last one reconciled successfully. Reconciliation is needed while `reconciledGeneration` is absent or lower than `generation`. |
| **statusGeneration** | Header counting status updates: 1 for a new resource, +1 per `StatusUpdated`, `DeletionRequested` and `Deleted` event (the last two move the derived phase). A status writer passes the value it read as a precondition and fails with a status conflict if it is stale (compare-and-swap). |
| **Reconciliation** | Driving actual state toward the spec (e.g. `SecretSet` materializes its encrypted read-side projection). |
| **Resource controller** | A level-triggered component (`ResourceController`) that, asked about one resource, does its next step. An outbox consumer asks on each lifecycle message, a startup scan on each unsettled resource. See [Resource controllers](#resource-controllers). |
| **Controller name** | `SimpleResourceControllerSpec::NAME`, the name of the controller's outbox consumer and startup job (persisted, see [gotchas](#17-extension-points--gotchas)). |
| **Ref** | Identifies exactly one resource *instance* (`ResourceRef`), by UID or by exact name **plus type** — a name alone is not unique across types — optionally account-scoped. A batch is `Vec<ResourceRef>`. |
| **Selector** | Matches zero or many resource *instances* (`ResourceSelector`), by SQL `LIKE` name pattern and/or UID. Several selectors act as a logical OR. |
| **SpecViewOpts** | Options controlling how sensitive spec fields render, `{ revealed: bool }` today. `revealed: false` (default) returns stored ciphertext as-is; `revealed: true` decrypts. A struct, not an enum, so future spec-view options can be added without growing every call site's argument list. No "redacted" mode today. |
| **Dispatcher** | Per-type adapter (`ResourceCrudDispatcher`, …) registered in `dill`, resolved by schema metadata through `ResourceDispatcherFactory`. |
| **Facade** | The single API seam (`ResourceFacade`); local or remote-GraphQL impl. |
| **TypeRef** | A label/annotation *key*: a short `TypeName` (e.g. registered `environment`, or free-form `env`) or a full schema URI, per ODF RFC-018 (`odf::metadata::resource::TypeRef` = `Uri \| Name`). `Ord`, so a `BTreeMap` key; serializes as a plain string. |
| **Labels / Annotations** | `headers.{labels,annotations}`: `BTreeMap<TypeRef, ResourceLabelValue>` / `ResourceAnnotationValue` (JSON keyed by `TypeRef`, not flat `String → String`). A value is typed when its key is registered and its type known, and the stored JSON otherwise; `labels.get::<C>()` decodes either, and a map accepts only values of its kind (`ResourceLabelType`, `ResourceAnnotationType`). Manifest input starts as ordered `Vec<(TypeRef, Value)>` so duplicate keys can be rejected before map construction; registered extension keys are canonicalized to schema URI and parsed into their typed value during facade apply preparation, so persistence validates only values still in JSON form. Loading does the same for stored values (`ResourceEventStoreBridge`, through `ResourceExtensionSchemaRegistry::type_stored_values`): a value stays JSON only when its key is free-form, or when its schema no longer accepts it, which is logged. Per RFC-018, labels are meant to be indexed/queryable and annotations not: **string-valued** labels are indexed via `resource_labels_projection` and selectable with `--label`/`-l`; non-string values are stored but not indexed, so they can never be matched by an equality filter. Annotations are never indexed. |

#### Status fields

- `ResourceStatus` holds `phase`, the optional `observedGeneration`, `observedAt`,
  `reconciledGeneration` and `reconciledAt`, and `conditions`, a `TypeRef → JSON` map.
- On a `Resource` (domain and GraphQL), `status` is always present: a new resource starts
  `Pending`, with the conditions its `Created` event carries ([Events](#events)). Only the persisted
  `ResourceSnapshot` row holds an `Option` (`None` before the first write completes).
- The built-in ODF `ReconciliationError` condition (`code`, `message`) is present while the latest
  reconciliation or cleanup has failed; only the framework writes it. Its message is cut, with a
  trailing `…`, to fit the condition's size limit (`new_reconciliation_error`), so a failure can
  always be recorded.
- The Kamu `CreationProvenance` condition records who created the resource and through which
  boundary ([§5, Creation provenance](#creation-provenance)).

---

## 3. Invariants

The rules below hold across the framework. They are the contract a maintainer (or coding agent) must
not break; most are enforced in code and exercised by tests — pointers given where useful.

- **`ResourceID` is immutable and server-allocated.** A new resource's UID comes from
  `GenericResourceQueryService::allocate_id()`; callers cannot choose it. Once assigned it never
  changes (it is the primary key — see [§6](#6-persistence-model)).
- **`(account_id, schema, name)` is unique among resources not being deleted.** Enforced by a
  case-insensitive unique index on `(account_id, resource_schema, resource_name)`, partial
  `WHERE deletion_requested_at IS NULL` ([§6](#6-persistence-model)). Names are stored lowercased.
- **`$schema` is the resource type identity.** A schema URL is parsed into base/context/version/name
  for validation and display, but dispatch and persistence compare the full canonical schema — carried
  as a `TypeUri` and string-equal on the wire/in storage (the dill registry key is an equivalent
  `&'static str`, see [§9](#9-services-kamu-resources-services)).
- **Selectors are presentation names, not manifest identity.** CLI and GraphQL selectors still use
  friendly selector names and aliases (`VariableSet`, `variablesets`, `vs`, `SecretSet`, `secretsets`,
  `ss`), typed as `ResourceTypeSelectorRaw` before resolution, which are resolved to a
  `ResourceTypeDescriptor.schema` before repository or dispatcher access.
- **`headers.generation` changes only when desired state changes.** It starts at 1 on create and is
  bumped by the aggregate only when an apply produces a real headers/spec change (`Update`), once
  per apply even when both change; an unchanged apply is `Untouched` and does not bump it.
- **Status is written only through `StatusUpdated`, by the lifecycle service.** Header and spec
  updates never write status ([`Pending` is derived](#lifecycle-state-machine)). Each
  `StatusUpdated` bumps `headers.statusGeneration`, as do `DeletionRequested` and `Deleted`, since
  they change the derived phase. Every status write is conditional on the `statusGeneration` its
  writer read.
- **`status.observedGeneration <= headers.generation`** when present. A new resource has no
  observed generation. Reconciliation sets `observedGeneration` to the generation it starts on;
  `needs_reconciliation()` is true until that generation is also reconciled, so a `Failed` resource
  or one left in `Reconciling` still needs it.
- **`status` is never accepted from manifests.** It is server-owned end to end; manifests use
  `deny_unknown_fields`, so a `status` key is rejected ([§5a](#5a-resource-anatomy--input-vs-auto-generated)).
- **`SecretSet` plaintext never crosses a durable boundary.** It is encrypted by its
  [pre-apply hook](#preparing-a-spec) *before the first event/snapshot write*; plaintext must not
  appear in events, snapshots, the read-side projection, logs, GraphQL responses, CLI output, diffs,
  or outbox payloads
  ([Secret handling](#secret-handling-invariant)).
- **Local and remote facade behavior must match for all contract-tested cases.** The `contract_test!`
  suite runs each case against both implementations; new facade behavior must be added there
  ([§15](#15-tests)).
- **Ref-keyed operations exist only in batch form**; a single-resource call is a one-element batch.
  A scalar method would be a second implementation of the batch pipeline's contract
  ([§10](#10-facade-kamu-resources-facade)).
- **Batch operations preserve the positional `request_index`.** `BatchResourceResponse` reports each
  success/problem tagged with the originating request index, so partial results map back to inputs.
- **A resource is always scoped to exactly one account**, fixed by the persistence key; cross-account
  visibility is denied by treating out-of-account UIDs as not-found ([§7](#7-account-resolution--authorization)).

---

## 4. Layered architecture

Dependency injection is handled by **`dill`** (a catalog/IoC container). Each crate exposes a
`register_dependencies(&mut CatalogBuilder)` that the application composes in order.

```mermaid
flowchart TD
    subgraph adapters["Entry points"]
      CLI["CLI commands<br/>(app/cli)"]
      GQL["GraphQL adapter<br/>(adapter/graphql)"]
    end

    CLISVC["CLI resource services<br/>(facade factory, discovery,<br/>selection, summary)"]
    FACADE{{"ResourceFacade<br/>(single API seam)"}}
    LOCAL["LocalResourceFacadeImpl"]
    REMOTE["RemoteGraphqlResourceFacadeImpl<br/>(cynic GraphQL client)"]

    subgraph domain["Domain + services"]
      REG["ResourceDispatcherFactory<br/>lookup by schema metadata"]
      DISP["ResourceCrudDispatcher&lt;R&gt;<br/>per-type"]
      UC["Use cases&lt;R&gt;<br/>apply / request deletion"]
      CTL["Resource controllers<br/>reconcile / complete deletions"]
    end

    STORE[("Event store + ResourceRepository<br/>(snapshots)")]
    OUTBOX[("Outbox<br/>ResourceLifecycleMessage")]

    CLI --> CLISVC --> FACADE
    GQL --> FACADE
    FACADE --> LOCAL
    FACADE --> REMOTE
    REMOTE -.HTTP GraphQL.-> GQL
    LOCAL --> REG --> DISP --> UC
    UC --> STORE
    UC --> OUTBOX
    OUTBOX --> CTL --> STORE
```

Note the loop: the **remote** facade implementation calls back into the GraphQL adapter of a remote
server, whose resolvers in turn use a **local** facade there. Local and remote thus share contract
behavior (verified by the same contract tests — see [§15](#15-tests)).

**Crates:**

| Crate | Path | Role |
| --- | --- | --- |
| `kamu-resources` | `src/domain/resources/domain` | Base domain model: traits, values, manifests, events, repo & dispatcher interfaces, use-case traits, messages. |
| `kamu-resources-services` | `src/domain/resources/services` | Implementations: the generic per-type components (event store bridge, persistence, query services, use cases, dispatchers, the simple controller) and their registration, the dispatcher registry, message handlers. |
| `kamu-resources-facade` | `src/domain/resources/facade` | The `ResourceFacade` trait and its local implementation. |
| `kamu-adapter-resources-facade-graphql` | `src/adapter/resources-facade-graphql` | The remote implementation of `ResourceFacade`, over GraphQL. |
| `kamu-resources-facade-tests` | `src/domain/resources/facade-tests` | Cross-implementation contract tests enforcing local/remote symmetry for covered behavior. |
| `kamu-configuration` / `kamu-configuration-services` | `src/domain/configuration/{domain,services}` | Concrete types: `VariableSet`, `SecretSet`. |
| `kamu-storage` / `kamu-storage-services` | `src/domain/storage/{domain,services}` | Concrete type `Storage`, incomplete ([§14](#14-concrete-resource-types-kamu-configuration)). |
| `kamu-task-system` / `kamu-task-system-services` | `src/domain/task-system/{domain,services}` | Concrete type `Task`, next to the flow system's tasks ([task-resources.md](task-resources.md#2-task-resource)). |

---

## 5. Domain model (`kamu-resources`)

Module layout: `core/`, `state/`, `values/`, `validation/`, `views/`, `manifests/`, `services/`,
`repo/`, `dispatchers/`, `messages/`, `use_cases/`.

### Core traits

A resource is layered as a stack of traits. The base is **`DeclarativeResource`** — a resource has a
`Spec` (per-kind) and a backing `ResourceState`
([`core/declarative_resource.rs`](/src/domain/resources/domain/src/core/declarative_resource.rs)).
Unlike `Spec`, status is **not** an associated type: every resource kind shares one canonical
`ResourceStatus` (the ODF RFC-018 shape — phase/conditions/observed-generation), so there is no
per-kind variation to parameterize over. `status()` returns the concrete `ResourceStatus` directly.

**`Spec` vs `SpecInput`.** `Spec` is the resolved, stored shape — what a snapshot persists and what
`get`/`list` return. `SpecInput` is the write-path shape decoded straight from a manifest/apply
request; it is validated and linted (`ResourceValidateSpec`/`ResourceLinterSpec` run against
`SpecInput`, not `Spec`), carried unconverted through `ApplyResourceParams` and into the
`Created`/`SpecUpdated` events, and converted to `Spec` exactly once — lazily, at projection/replay
time (`ResourceSpecFromInput::try_from_input`, called from `project_resource_state` in
`core/resource_state_projector.rs`) — mirroring how `ResourceHeadersInput` is threaded through
events and converted to `ResourceHeaders` via `ResourceHeaders::from_input` at the same projection
step (see below). `VariableSet` and `SecretSet` declare `SpecInput` as a separate newtype,
field-identical to `Spec`, so validation and linting attach to the write-path type. `Storage` uses
one type for both, with the identity conversion from `declare_identity_resource_spec_from_input!`.
The conversion may fail: `Task`'s `SpecInput` holds a manifest or the canonical form, and only its
pre-apply produces the canonical one, so a stored manifest fails to project as an invariant
violation and the resource does not load. The conversion checks nothing that a later version may
tighten: such rules belong in `ResourceValidateSpec::validate`, which runs when a spec is written, or
resources already stored would stop loading.

**Validating an update.** A create runs `ResourceValidateSpec::validate`; an update that
[changes the spec](#spec-changes) runs `validate_update(current)`, where `current` is the stored spec in input form. Its default is
`validate`. A type whose rules can get stricter than data already stored overrides it, so that an
old entry does not block every later write to its resource: `VariableSetSpecInput` and
`SecretSetSpecInput` skip the name rule for names `current` already has, skip the value rules for
unchanged entries, and let a set already over the entry limit shrink but not grow. This is what
keeps the env-var backfill's keys, such as `key-1`, which predate the name grammar and which
`${{ env.key-1 }}` templates still reference, from freezing their datasets' variables.

**`ManagedResource`** adds the lifecycle + reconciliation transitions
([`core/managed_resource.rs`](/src/domain/resources/domain/src/core/managed_resource.rs)).
Note that `needs_reconciliation()` is derived from `generation` vs the status:

```rust
pub trait ManagedResource: DeclarativeResource + ResourceStatusRules {
    type ReconcileError: ResourceReconcileError;
    type LifecycleError;

    fn needs_reconciliation(&self) -> bool { /* deletion not requested, generation not yet reconciled */ }
    fn needs_cleanup(&self) -> bool { /* deletion requested, not completed */ }

    fn try_create(now, id, headers: ResourceHeadersInput, spec: Self::SpecInput) -> Result<Self, LifecycleError>;
    // One apply passes the same `new_generation` to both
    fn try_update_headers(&mut self, now, new_headers: ResourceHeadersInput, new_generation) -> ...;
    fn try_update_spec(&mut self, now, new_spec: Self::SpecInput, new_generation) -> ...;
    // A repeated request is a no-op. Headers and spec updates are then rejected with
    // `ResourceDeletionInProgressError`
    fn try_request_deletion(&mut self, now) -> ...;
    // Keeps the name; a no-op once deleted. An invariant violation unless deletion was
    // requested, since completing it would skip the cleanup
    fn try_complete_deletion(&mut self, now) -> ...;
    // Compare-and-swap on `statusGeneration`: a stale expected value is a status conflict
    fn try_update_status(&mut self, now, expected_status_generation, new_status) -> ...;
    // Build the next status with `ResourceStatusExt` and call `try_update_status`. The outcome
    // ones are skipped when `expected_generation` is no longer current.
    fn try_mark_reconciliation_started(&mut self, now, expected_status_generation) -> ...;
    fn try_mark_reconciliation_succeeded(&mut self, now, expected_generation, expected_status_generation) -> ...;
    fn try_mark_reconciliation_failed(&mut self, now, expected_generation, expected_status_generation, error) -> ...;
    // `ReconciliationError` with code `cleanup-failed`; skipped unless the resource waits for cleanup
    fn try_mark_cleanup_failed(&mut self, now, expected_status_generation, error) -> ...;
}
```

**`EventSourcedResource`** binds the resource to the `event-sourcing` crate — its
`ResourceState` is an event `Projection` over `ResourceEvent<SpecInput>`
and an aggregate. This is the bound that all generic use cases require.

**Presentation & descriptor traits:**

- **`ResourceSchemaProvider`** — exposes `fn type_uri() -> &'static TypeUri`, the canonical schema URL
  (as a `TypeUri`) for the resource, backed by a `'static` value (a `LazyLock<TypeUri>` from the ODF
  codegen) ([`core/resource_descriptor.rs`](/src/domain/resources/domain/src/core/resource_descriptor.rs)).
- **`ResourcePresentation`** — exposes a `ResourcePresentationDefinition` with `canonical_selector:
  ResourceSelectorName`, `selector_aliases: &'static [ResourceSelectorName]`, and per-type list
  columns for table/`list` rendering.

  > Routing does not go through a `ResourceDescriptor`/`DESCRIPTOR` const; the registry keys
  > dispatchers on `dill` metadata (`ResourceDispatcherMeta`, the schema alone) and compares it
  > against the target `TypeUri` — see [§9](#9-services-kamu-resources-services) for the const-string details.

### Preparing a spec

A type may have one `ResourceSpecPreApply`
([`use_cases/resource_spec_pre_apply.rs`](/src/domain/resources/domain/src/use_cases/resource_spec_pre_apply.rs)),
a DI component that the apply planner runs first in both plan and apply, before validation. It may use
other services, so it fills defaults, resolves references to identities, and encrypts secrets. It
gets the applying principal, the account and the current spec, and it may reject.

- **It runs before the [operation guard](#per-type-guard-and-placement).** What its answers reveal
  about the objects a spec refers to, they reveal to a principal the guard may still refuse. A
  reference to an object the principal cannot read is answered as missing (`TaskSpecPreApply`).
- **What is equivalent comes back in its stored form.** Otherwise applying the same manifest again
  would change the resource, or, for an immutable spec, be rejected. A reference by ID or DID that
  matches the stored one is kept without being resolved, so it is a no-op even after its object was
  renamed or deleted. A reference by name is resolved, since another object may have taken the name.
  The type decides what is equivalent: `SecretSet` keeps the stored ciphertext of an equal
  plaintext, but takes a given JWE token as a new value.
- **Preparing a prepared spec again changes nothing.**
- **It has no side effects.** It runs for plans too, again when [placement](#per-type-guard-and-placement)
  moves the resource to another account, and again in an apply that loses a race for its name.
- **Defaults are filled here, never in `ResourceSpecFromInput::try_from_input`.** That runs on every
  replay, so changing a default there would change specs already stored.
- **A default of a field the type does not allow to [change](#spec-changes) never changes.** Applying
  again a manifest that omits the field would be rejected.

### Spec changes

`DeclarativeResource::validate_spec_change(current, new)` is the rule of a type for changing the
spec of an existing resource. It allows every change by default. A type may refuse some changes, such
as those of one field, or all of them, which makes its spec immutable
(`ResourceSpecChangeRejectedError::immutable`). An apply with a changed spec takes these steps, in
plan and apply alike (`try_update_resource_spec`):

1. The prepared spec is compared with the stored one. An equal one is a no-op, and is not validated
   again: rules added since it was accepted do not concern it.
2. The type's rule decides. A refusal rejects the apply as a whole, headers included, with the
   category `ImmutableFieldChanged` and the type's reason.
3. `validate_update` checks the new spec (see "Validating an update" under [Core traits](#core-traits)).

- Headers of a type with an immutable spec stay mutable, and changing them bumps the generation as
  for any other type.
- The rule sees the two specs only. A check that needs a service belongs in the
  [preparation](#preparing-a-spec). The rule itself does not: for some types preparation runs before
  access is checked, so a refusal there could reveal something about the current spec.
- It is the type's rule and not its controller's: a controller runs after the apply has committed, so
  it could not refuse it, and a plan must give the same answer.
- The projector does not apply the rule to stored events, so a type may become stricter while
  resources changed before still load.

### Owner references

`headers.ownerReferences` names the resources that own a resource, up to `MAX_OWNER_REFERENCES`. It
is a record for lineage and for controllers that act on what a resource owns; the framework itself
neither deletes nor blocks anything by it. Accounts are a different kind of owner.

- **A manifest names an owner** by ID, or by type and name, also as `Type:name`. The account, if
  given, must be that of the resource, which is the default. ODF has no such rule.
- **The facade replaces type names by schemas, and the planner resolves the owners**
  ([`owner_reference_resolver.rs`](/src/domain/resources/services/src/services/owner_reference_resolver.rs)),
  so plan and apply decide alike. Events and headers carry full handles only. A handle records what
  the owner was like when it was added, so its name may be out of date. Its account is always that of
  the resource (`ResourceHeadersExt::set_account`).
- **A new owner must be a live resource of the same account,** other than the resource itself, named
  once, and it must match every given part of the reference. Anything else rejects the apply. An
  apply also writes the row of each new owner without changing it
  (`ResourceRepository::touch_live_resources`), so it conflicts with a concurrent deletion request
  of the owner: if the request commits first, the apply is rejected; otherwise the request waits
  for the apply, and whatever lists the owned resources after writing the request sees the new
  one. A plan only reads the owners, since its transaction may commit. Owners kept by ID are not
  written.
- **An owner the resource already has is kept without being looked up,** whatever became of it, if
  it is referenced by ID. A resource therefore stays updatable after its owner is renamed, deleted
  or purged. Of the other parts, the account and the type must match, since they never change; the
  name is not checked. A reference by name is always resolved, since another resource may have taken
  the name.
- **An owner may be something that is not stored as a resource,** such as a flow, if it has a
  permanent resource ID. Only code can name one, in `ApplyResourceParams::non_resource_owner`: it is
  added after the other owners without a lookup, in the account of the resource, and stored the same
  way. A manifest can neither add nor drop such an owner: naming a new one is rejected, and omitting
  a current one keeps it.
- **The set of owner IDs is what counts as the value:** another order changes nothing. A changed set
  bumps the generation like any headers change.
- **An apply that omits the references clears them,** as it does labels, except owners that are not
  resources. Code that rebuilds the headers of an existing resource carries them over, as
  `DatasetEnvVarMutationAdapter` does.
- **A dry run of a batch does not see the resources the batch creates,** so it rejects a resource
  owned by one of them, which applying the batch accepts.
- **The references form a graph that may have cycles.** Only a resource owning itself is rejected:
  two resources may own each other, and a check at apply could not exclude that without locking
  every resource on the path. Whatever follows the references, such as a cascade, must remember
  what it has visited.

`resource_owners_projection` indexes the owners for
[searches by owner](#10-facade-kamu-resources-facade). `ResourcePersistenceService` writes it
when the owners change. The owned resource must exist; the owner may be gone.

### Target dataset

A type whose resources work on a dataset takes it from the spec in
`DeclarativeResource::TARGET_DATASET_ID`, by default none. `resource_target_datasets_projection`
indexes it for [searches by target](#10-facade-kamu-resources-facade), and
`ResourcePersistenceService` writes it when the target changes. The dataset belongs to another
context and may be gone. Only `Task` has a target.

### Events

`ResourceEvent<TSpec>` is the event-sourcing alphabet:
`Created`, `HeadersUpdated`, `SpecUpdated`, `StatusUpdated`, `DeletionRequested`, `Deleted`.

- `Created` carries the conditions every new resource starts with: its `CreationProvenance` and
  the type's own (`ResourceStatusRules::initial_conditions`), so no `StatusUpdated` follows
  creation. The field is absent in events stored before resources started with conditions, which
  replay without them.
- `HeadersUpdated` and `SpecUpdated` carry the new `generation`. `HeadersUpdated.new_generation` is
  optional; an event without it leaves the generation as is.
- `StatusUpdated` carries the whole new status, written by a reconciliation or cleanup transition
  or by a condition patch. It bumps `statusGeneration` and `updatedAt`.
- `DeletionRequested` sets `deletionRequestedAt` and bumps `statusGeneration`. After it the
  projector accepts only `StatusUpdated` and `Deleted`.
- `Deleted` sets `deletedAt` and bumps `statusGeneration`. Resources deleted before
  `DeletionRequested` existed have a `Deleted` event alone; replaying it also sets
  `deletionRequestedAt`. The `tombstone_name` of older `Deleted` events is ignored.
- The projector derives the phase after each of them, and after every other event
  ([state machine](#lifecycle-state-machine)); that derivation is not a status update.

`Created.spec` and `SpecUpdated.new_spec` are instantiated with `R::SpecInput`, not `R::Spec` — the
event log stores what was submitted, as [prepared](#preparing-a-spec), same as
`Created.headers`/`HeadersUpdated.new_headers` store `ResourceHeadersInput`. The `ResourceState`
projection folds these into current state, converting `SpecInput` -> `Spec` (and `ResourceHeadersInput`
-> `ResourceHeaders`) at fold time — see `Spec` vs `SpecInput` above.

### Creation provenance

Work that runs after a request has ended, such as task admission, still needs to know who created
a resource. Apply records it as the `CreationProvenance` condition
(`https://kamu.dev/schemas/resource/v1alpha1/conditions/CreationProvenance`) in the `Created`
event of every type:

- `principal`: the ODF `PrincipalHandle` of the acting `Principal` (`User` or `Node`);
- `origin`: `Api` with the API kind (`GraphQl`, `Rest`, `FlightSql`), `Cli`, or `Internal` with
  the stable name of the producer and a `detail` the producer defines.

It can be trusted as the creator's identity, never labels or other fields users write:

- **Server-written.** `ApplyResourceParams::provenance` (and the CRUD dispatcher request) carries
  it; it is recorded on create and ignored by an update. The facade builds it with
  `request_creation_provenance` from the `Principal` and the `RequestOrigin` of the request
  ([identity](identity.md#who-registers-it)); internal producers that apply directly pass their
  own. A remote apply records the server's boundary, never an origin the client claims.
- **Never from manifests**: apply accepts no status.
- **Locked**: a condition patch that sets or removes it is `FrameworkOwned`
  ([Condition patches](#condition-patches)).

Resources created before it was recorded have none; readers treat a missing provenance as
unknown.

### Repository

`ResourceRepository` (`repo/`) is the persistence seam: allocate an id, create/update snapshots
(with optimistic `expected_last_event_id`), read by id or name (singly and in batch), and run
scoped searches — `search_resource_handles` / `list_resource_snapshots` plus their `count_*`
siblings, which share the scope predicate and must agree with it.

**Batch reads return rows in request order.** `resolve_resource_ids_by_names`,
`find_resource_handles_by_ids`, `find_resource_snapshots_by_ids` and
`find_resource_snapshots_by_schema_and_ids` return rows ordered to match the input slice; rows that
do not exist or belong to another account are simply absent, so a result may be *shorter* than the
request but never reordered. Callers rely on this to zip results back onto
positional `request_index` values. Postgres pins the order in SQL with `array_position`; SQLite has
no equivalent, so its repository re-sorts in Rust after the query (`IN (...)` makes no ordering
promise); the in-memory backend iterates the request slice directly. Pinned by the shared repository
suite, which asserts the *reversed* request too — an arbitrary-but-stable scan order would pass a
forward-only assertion.

**Visibility.** Reads by id return a resource in any state. Name resolution, searches, listings and
their counts take a `ResourceVisibility`:

| `ResourceVisibility` | Live | Being deleted | Deleted | Order of listings and searches |
| --- | --- | --- | --- | --- |
| `Active` | yes | — | — | last update, newest first |
| `IncludeDeleting` | yes | yes | — | last update, newest first |
| `IncludeDeleted` | yes | yes | yes | live ones as above, then the others by deletion time, newest first |
| `DeletedOnly` | — | yes | yes | deletion time, newest first |

- The deletion time is `deletedAt`, or `deletionRequestedAt` while the deletion is not completed. A
  partial index, `idx_resources_deletion_time`, serves the `DeletedOnly` listing of one account and
  type in order; wider listings are sorted.
- A name may resolve to several IDs unless only live resources are visible: the live one first, then
  those being deleted, oldest request first, then the deleted ones, newest deletion first. The
  facade narrows this for `IncludeDeleting`, the default of the CLI and GraphQL
  ([§10](#10-facade-kamu-resources-facade)).
- `find_resource_id_by_name` and `find_resource_ids_by_schema_and_label(_any_account)` see live
  resources only; label filters in a search follow its visibility.
- **A read by id does not tell that a resource still exists.** Code that acts on the resource checks
  `deleted_at`, as `find_owned_snapshots` and `ensure_resource_id_matches_type` do.

**Label filters apply only to scoped searches**, never to direct identity reads: the scoped calls
carry their pairs per row inside `ResourceScope`, while the by-id/by-name reads take none at all.
The same calls take a `ResourceSearchFilter`, an optional owner ID and target dataset IDs that apply
to every row.

`ResourceRepository::find_unsettled_resource_ids` finds the resources a controller must act on at
startup; see [Unsettled resources](#unsettled-resources).

### Dispatchers

The generic code can't name a concrete `R` at the API boundary, so dynamic dispatch is keyed by
descriptor. `ResourceCrudDispatcher` is the main one (also `ResourcePresentationDispatcher`,
and a spec-view dispatcher that reveals/decrypts sensitive
spec fields on request). Each carries
schema plus presentation metadata as `dill` metadata for registry lookup
(see [§9](#9-services-kamu-resources-services)).

Code that knows the type needs no dispatcher: it injects `TypedResourceQueryService<R>` and the
[use cases](#use-case-traits) of `R`, so specs and states stay typed. `ResourceCrudDispatcherImpl<R>`
is the JSON layer over those same use cases.

### Use-case traits

Generic, `R`-parameterized contracts in `use_cases/`: `ApplyResourceUseCase<R>` (two-phase, below)
and `RequestResourcesDeletionUseCase<R>`, plus the non-generic
`RequestAccountResourcesDeletionUseCase`. Reconciliation and the completion of deletions are not use
cases: the type's [resource controller](#resource-controllers) runs them.

Reads are deliberately absent from this list. Typed per-type read use cases would each run their own
paginated query, which cannot paginate correctly across types — page 2 of a merged result is not
page 2 of each type. All reads instead go through the schema-agnostic `GenericResourceQueryService`,
which takes a `ResourceScope` and answers a multi-type request in one query.

### 5a. Resource anatomy — input vs auto-generated

Only a subset of a resource is user-authored: a manifest carries `$schema`,
`headers.{id?, account?, name?, labels, annotations, ownerReferences}` and `spec`, and nothing else
— `deny_unknown_fields` rejects `status`, timestamps and `generation`, which are server-owned. The
framework generates the remaining headers (`id`, resolved `account`, `generation`,
`status_generation`, `created_at`/`updated_at`/`deletion_requested_at`/`deleted_at`) and the whole
`status`. `SecretSet` goes further: authored
plaintext is encrypted *before the first durable write*, so its persisted `spec` is server-derived
too (see [Secret handling](#secret-handling-invariant)).

**→ [Resource anatomy — authored vs generated](resources-anatomy.md)** — the field-by-field
breakdown: manifest/headers/status structs, the codegen-alias convention and why these are ODF
aliases rather than hand-rolled types, well-known annotations, label/annotation canonicalization,
and the persisted `ResourceSnapshot`.

---

## 6. Persistence model

Resources are **event-sourced with a materialized snapshot per resource**. Storage backends live in
`src/infra/resources/` (`postgres`, `sqlite`, `inmem`), all implementing the domain
`ResourceRepository` + raw event-store traits and sharing the cross-backend test suite in
`src/infra/resources/repo-tests/`. Schema is defined by
[`migrations/postgres/20260815100000_resources.sql`](/migrations/postgres/20260815100000_resources.sql)
and the later `*_resource_*` migrations (SQLite mirrors alongside).

**Two tables** hold the resources (the indexes that find unsettled ones are described under
[Unsettled resources](#unsettled-resources)):

- **`resources`** — one row per resource (the snapshot): `resource_id` (UUID, **PK**),
  `account_id`, `resource_schema`, `resource_name`, `labels`/`annotations`
  (JSONB), `owner_references` (JSONB, nullable), `spec` (JSONB), `status` (JSONB, nullable),
  `generation`, `status_generation`, `created_at`/`updated_at`,
  `deletion_requested_at`/`deleted_at` (nullable), `last_event_id`, and `purge_at` (nullable,
  not part of the snapshot: [Retention](#retention)). **Uniqueness:** a unique index
  on `(account_id, resource_schema, resource_name)`, case-insensitive, partial
  `WHERE deletion_requested_at IS NULL`.
  An index on `(account_id, resource_schema, status->>'phase')` backs the summary projection.
  `labels`/`annotations` are untyped JSONB with **no index of their own**; label selector queries
  are served by the separate `resource_labels_projection` table (below), never by scanning this
  JSONB. There is no dedicated
  `description` column: `description` lives inside `annotations` as the first well-known
  annotation entry, so adding future well-known annotations needs no schema change.
- **`resource_events`** — append-only log: `event_id` (BIGINT from a sequence, PK), `resource_id`
  (FK → `resources`), `resource_schema`, `event_time`, `event_type`, `event_payload` (JSONB).

**Source of truth.** The event log is authoritative — aggregates are rebuilt by projecting events
(`EventSourcedResource::load`). The `resources` row is a **derived snapshot** maintained in the same
transaction as the event append; it exists for efficient queries/listing/uniqueness and should never
diverge. If they ever disagree, the events win and the snapshot is the bug. `purge_at` is the
one column no event records ([Retention](#retention)).

**List columns.** Concrete resources do not extend status with per-type `stats`. Presentation
columns are derived from the current spec/read model instead: `VariableSet.variables` is
`spec.variables.entries.len()`, `SecretSet.secrets` is `spec.secrets.entries.len()`, and
`Storage.provider` / `Storage.detail` are derived from the storage spec.

**Optimistic concurrency.** `update_resource` is a compare-and-set on `last_event_id`: the update
only applies if the stored `last_event_id` equals the caller's `expected_last_event_id`; otherwise it
returns `UpdateResourceError::concurrent_modification()`. A unique-constraint violation surfaces as
`UpdateResourceError::Duplicate`, which the apply use case reports as an internal error.

**Taken names.** `create_resource` inserts with `ON CONFLICT … DO NOTHING` on the unique name index
and reports a row that was not inserted as `CreateResourceError::Duplicate`. The statement does not
fail, so the transaction stays usable: Postgres would otherwise abort it, and the apply retries in
it ([§8](#8-rename--conflict-rules)).

**Soft delete in two steps.** Rows are never removed ([(c) Deletion](#c-deletion)):

- Requesting deletion sets `deletion_requested_at`, which takes the row out of the unique name
  index. The name is free for a new resource at once, while the resource being deleted still
  carries it.
- Completing the deletion sets `deleted_at`. The deleted resource keeps its name, so several
  deleted resources and a live one may carry the same name.
- A deleted resource keeps its rows in `resource_labels_projection`, `resource_owners_projection`
  and `resource_target_datasets_projection`, so label selectors and searches by owner or target
  find it.
- Names, searches and listings hide resources whose deletion was requested unless asked; see
  [Repository](#repository). The summary counts them as `deleting` and `deleted`, and the total
  includes both.

**Migration / backfill.** Schema changes are ordinary SQLx migrations under `migrations/{postgres,sqlite}`.
There is a precedent for data backfill into resources —
`20260815130000_backfill_env_var_resources.sql` migrates legacy dataset env-vars into `VariableSet`
resources; new types that supersede existing data should follow that pattern (additive migration +
backfill, never rewriting the event log in place).

**Rewrites of the event log in place** are the exception, not a pattern for routine changes, which
add an event and keep old ones readable. There are two:

- `20261015072340_resource_status_events.sql` replaced the events
  `ReconciliationStarted`/`Succeeded`/`Failed` with `StatusUpdated`: these events have no Rust type
  to decode into, and keeping them readable would mean keeping their whole status logic. It folds
  each resource's events in SQL into the status each of them produced, aborts unless the folded
  final status matches `resources.status` (timestamps aside, as their text form varies), and
  derives the snapshot rows again the way the rewritten events replay.
- `20261021120000_resource_reconciliation_error_condition.sql` rewrites the conditions in
  `StatusUpdated` payloads and in `resources.status`: it drops the Kamu `Ready`/`Reconciling`
  conditions, which have no registered extension dispatcher, so durable-state validation would
  reject them ([§9](#9-services-kamu-resources-services)), and turns a failed `Ready` into the ODF
  `ReconciliationError` condition.

A backfill that synthesizes an event log must satisfy two invariants that are easy to miss in SQL,
because both produce resources that load fine at the SQL level yet are unreadable and unwritable
through the API:

- **`event_id` must increase in causal order per resource.** The store replays strictly
  `ORDER BY event_id` and the projection can only initialize from `Created`; if
  `StatusUpdated` gets a lower id, loading fails with
  `Cannot initialize ... from event StatusUpdated`. Emit the events from one ordered
  `INSERT ... ORDER BY` rather than from sibling data-modifying CTEs — Postgres does not define
  the execution order of those, so `nextval` may number them backwards.
- **`headers.account` must be a full `ResourceOwnerRef` object** (`{id, did, name}`), matching what the
  runtime writes. A bare DID string deserializes into a partial ref, and the subsequent apply
  fails to load the resource. The `id` is the account *resource* UUID, so the migration adding
  `accounts.resource_id` has to run before any backfill that emits `Created` events.

**Schema/version upgrades.** The schema URL is part of resource identity, including its version
segment. Supporting a new schema version therefore requires an explicit compatibility/migration
story for that resource type: update manifests, projections, dispatcher registration, and any
existing rows/events that should move to the new schema.

### Retention

A deleted resource is kept for a retention period, after which it may be purged. The period starts
when the deletion completes, so a resource still being deleted has none.

- **Policy:** `ResourceRetentionPolicy` is `PurgeImmediately`, `RetainFor(duration)` or
  `RetainForever`. A type's policy is, first found: the node's entry for the type in
  `resources.retention.types`, the type's `DeclarativeResource::RETENTION_POLICY`, the node's
  `resources.retention.default`, which is 7 days unless configured. The configuration lists types
  by short name, and one that no registered type has stops the CLI at startup.
- **Deadline:** `complete_deletion` writes `purge_at = deleted_at + retention`, none for
  `RetainForever`, with `ResourceRepository::set_purge_deadlines` in its transaction. The deadline
  is a column of `resources` that no event records and the snapshot update leaves alone, so it is
  never recomputed: a policy change applies to later deletions only.
- **Queries:** `find_resources_due_for_purge(now, limit)`, earliest deadline first,
  `count_resources_due_for_purge(now)` and `find_nearest_purge_at(now)` span every account and
  type, on a partial index of `purge_at`.
- **Earlier deletions:** the migration adding `purge_at` gave resources already deleted 7 days
  from their deletion. A migration cannot read the node's configuration.

### Purge

`ResourceRetentionJob`, a [housekeeping job](housekeeping.md), removes a deleted resource once its
`purge_at` has passed: on the API server as an agent of its own, after a CLI command one batch at a
time. It never runs controller logic. Each batch is one transaction:

1. Find at most `batchSize` due resources, earliest deadline first (`find_resources_due_for_purge`).
   The query reads one more, which is not purged, to tell whether more are due.
2. Claim them: `claim_resources_for_purge(ids, now)` clears `purge_at` where it is still set and
   not after `now`, a compare-and-set in the `UPDATE`'s own `WHERE`. Of two purgers that
   found the same resources, the second waits for the first's rows and claims none of them, so
   each resource is purged once. The in-memory repository fails the second commit instead.
3. Delete the claimed resources' events (`delete_events_of_resources`).
4. Delete their rows (`purge_resources`), which take their labels, owners and configuration
   projections with them by cascade.
5. Post one `Purged` lifecycle message per type of the batch, and report the removed counts by
   type and whether more is due. No consumer acts on `Purged` yet: it is the only way for a later
   one, such as a cascade to owned resources or a cache outside the node, to learn that a resource
   is gone for good. The
   [finalizer](background-agents.md#finalizing-background-work-without-agents) delivers it after
   the batch, so a CLI command leaves no message behind.

A failed batch rolls back whole, so a crash loses nothing and the next batch purges the same
resources. The purge never touches the outbox: messages already posted about a resource, such as a
`StatusUpdated` carrying a task's outcome, are delivered after it is purged, so no consumer
needs to read a resource to learn how it ended, and a controller finds nothing to do for a resource
it no longer finds ([What `process` returns](#resource-controllers)).

**Purge contract.** Every table keyed by a resource ID (a column named `resource_id` or ending in
`_resource_id`, or one listed in `RESOURCE_ID_COLUMNS_OF_OTHER_NAMES`) has a foreign key to
`resources` with `ON DELETE CASCADE`, or is declared in `RESOURCE_KEYED_TABLES_WITHOUT_CASCADE`
with how its rows go. A column of another name is listed with a cascade or with the reason its rows
stay: `resource_owners_projection.owner_id` stays, since an owner may be purged before what it
owns, and the row goes with the owned resource.

| How | Tables |
| --- | --- |
| By the purge itself | `resource_events` |
| They outlive the resource, with the reason | `accounts`, `dataset_entries`, `flows`: the permanent resource IDs of accounts, datasets and flows, which are not stored as resources |

Both lists and the contract test are in the storage tests
([`resource_keyed_table.rs`](/src/infra/resources/repo-tests/src/resource_keyed_table.rs)). The
test reads the migrated schema of each database (`test_*_resource_purge_contract.rs`)
and fails for a resource-keyed table that is neither, and for a declaration that matches no such
table or column.

**In memory** there is no cascade. The in-memory repositories of what cascades in SQL (the labels and
owners projections, the configuration projections) register as `ResourceRemovalListener`, a trait of
`kamu-resources-inmem`, and the in-memory resource repository calls them on a purge. Tests on the
in-memory stack therefore see purged resources gone everywhere.

### Unsettled resources

- **`find_unsettled_resource_ids(schema, after, limit)`** returns, in ID order, the resources of a
  schema that are not reconciled at their current generation or whose deletion was requested and
  not completed. It is the [startup scan](#resource-controllers)'s query; `after` pages it.
- **Indexes.** The SQL backends run one branch per condition, joined by `UNION`, so each one can
  use its index:
  - `idx_resources_not_reconciled` serves "not reconciled at the current generation". It is a
    partial index on `(resource_schema, resource_id)`.
  - `idx_resources_deletion_pending` serves "deletion requested, not completed", with the same
    shape.
- **The reconciled generation is read from `status`, never stored apart from it.** On Postgres,
  the partial index condition is `COALESCE((status ->> 'reconciledGeneration')::BIGINT, 0) <
  generation`, and a query must repeat it verbatim for the planner to use the index. SQLite cannot
  use a partial index whose condition calls a function. It therefore defines `reconciled_generation`
  as a `VIRTUAL` generated column over the status, which is computed on read and never written by
  the application.

---

## 7. Account resolution & authorization

Every resource belongs to exactly one account, and that scoping is also the authorization boundary.
`ResourceAccountResolverImpl`
([`facade/local/resource_account_resolver_impl.rs`](/src/domain/resources/facade/src/facade/local/resource_account_resolver_impl.rs))
resolves account selectors; who may act on a resolved account is decided per type, below.

- **The default rule** decides for types without a guard of their own: the node, the account
  itself, or a platform administrator may use every resource of an account, for every operation.
  The framework does not know what makes an account usable. It asks `ResourceAccountAccessPort`
  ([`access/resource_account_access_port.rs`](/src/domain/resources/domain/src/access/resource_account_access_port.rs)),
  which the accounts context implements (`ResourceAccountAccessAdapter` in `kamu-accounts-services`,
  through `RebacService::is_account_admin`). A denial is `AccessError::Unauthorized`. An
  **anonymous** subject cannot resolve any account.
- **`headers.account` is optional** and defaults to the caller's own account, unless the type's
  placement puts the resource elsewhere ([below](#per-type-guard-and-placement)).
- **Account selector forms.** `account` (`ResourceOwnerRef`) carries `id`/`did`/`name`, all
  optional. The account is looked up by `did` if given, else by `name`; any other selector field(s)
  present are then checked for agreement against the resolved account (a mismatch on `id`, `did`, or
  `name` → `SelectorMismatch`). An empty selector (`{}`) parses successfully (the struct derives
  `Default`) but is rejected by the resolver itself with `EmptySelector`. So is a selector with only
  `id`: lookup needs `did` or `name`.
- **Remote calls.** For a remote context the CLI sends an access token. The server's authentication
  layer turns it into the caller (`CurrentAccountSubject`) and its `Principal`
  ([identity](identity.md#who-registers-it)), and the server's local facade resolves the account
  exactly as above — the client never asserts its own account id.
- **Local workspace context.** The resolver defaults `headers.account` to the workspace's caller
  (`CurrentAccountSubject`) and checks access for the `Principal` the CLI catalog registers beside
  it ([identity](identity.md#who-registers-it)); the same rules apply for cross-account targeting.
  Background work runs as `Principal::Node`, which the default rule lets target any account.
- **Resources of the node** belong to the [node as an owner](identity.md#the-principal), not to an
  account, so no selector finds them. Administrators reach them by UID; others get not-found.
- **UID belonging to a different account.** A ref with a UID and no account finds the resource in
  any account, for get, render, handles and delete. Then the operation guard decides whether the
  principal may read it there ([below](#per-type-guard-and-placement)), before its type or name is
  compared with the ref. A UID the principal may not read is reported as **not-found**
  (`ResourceIDNotFoundError`) for that ref alone, not "forbidden" — so existence is not leaked
  across accounts. A ref that names an account finds the resource only there, and a search by UID
  covers only the accounts of its selectors. A UID of the wrong schema yields
  `ResourceTypeMismatchError` in the domain and `ResourceLookupProblem::SchemaMismatch` at the
  facade boundary.
- **Account-deletion cascade.** When an account is deleted, `RequestAccountResourcesDeletionUseCase`
  requests deletion of that account's resources (see [§13](#13-data-flow-walkthroughs)). Resources
  already being deleted are included again, which posts their message again; deleted ones are skipped,
  so the cascade is idempotent with respect to prior deletions.

### Per-type guard and placement

A type may register two optional hooks
([`access/`](/src/domain/resources/domain/src/access/)), as it registers `ResourceSpecPreApply`.
Both take the principal as an ODF `PrincipalHandle`.

- **`ResourceOperationGuard<R>`** replaces the default rule for the type, and may delegate to it
  (`DefaultResourceOperationGuard`). `check_operation` and `check_operations` decide one
  `ResourceOperation`: `Create`, `Update`, `Read`, `Delete` or `List`. Its doc comment holds the
  type's rule table.
- **`ResourcePlacement<R>`** names the account that owns a resource with a given prepared spec,
  such as the owner of a dataset the spec targets.

Where each operation is decided:

| Operation | Decided | A denial |
| --- | --- | --- |
| Apply (plan alike) | In the apply use case, after placement: `Create`, or `Update` with the current resource | `AccountAccess`, the whole call |
| Get, render, handles, delete | First `check_account` before the query: allowed, denied, or per resource. Per resource, each loaded resource after | On the account, the whole call. Per resource, an unreadable one is not found and a readable one is an `Access` problem of its item |
| Search | Once per account the selectors name and type they ask for: `List`, with the target datasets of the search, if any (`ResourceListTargets`) | The whole call |

- **Placement runs after preparation.** The use case prepares the spec in the account the manifest
  names, or the caller's own, then places it. A manifest naming another account than the placement
  is rejected. One naming none moves there, so the current spec is looked up in the placed account
  and the spec is prepared again. Placing it again must give the same account.
- **The default rule decides what has no type to ask:** a type-less ref or selector in another
  account, the search's own-account default, and the summary. A search by target has types to ask:
  there a type-less selector stands for every type with a [target dataset](#target-dataset).
- **A guard never widens a query across accounts.** It decides which account may be used and
  whether the caller may see a resource there. Searches and lookups by name stay scoped to the
  accounts asked for; only a [lookup by UID](#7-account-resolution--authorization) finds the
  account from the resource.
- **An allowed `List` must not include a resource `Read` would hide.** A guard may allow more when
  the search is filtered: `ResourceListTargets.all_readable` says that the principal may read every
  target dataset, and `Task` lets those who also maintain every target list the tasks of those
  datasets in any account, as only maintainers read syncs.
- **The principal of an apply** is the one in its `CreationProvenance`, so internal producers are
  checked as the node.
- **An apply its caller has authorized** skips the check (`ApplyResourceAccessCheck::CheckedByCaller`).
  The dataset environment variable API is one: it checks `Maintain` on the dataset, then writes the
  dataset's sets in the owner's account for a maintainer who does not own it. The facade always
  checks.

---

## 8. Rename & conflict rules

The apply planner ([`services/apply_resource_planner.rs`](/src/domain/resources/services/src/services/apply_resource_planner.rs))
decides create vs update by resolving the target resource first:

- **No `id` in manifest** → resolve by `(account, schema, name)`. Found → update; not found → create
  (new UID allocated).
- **Neither `id` nor `name`** → always create, under a [generated name](#generated-names).
- **`id` in manifest** → load that exact resource (the "exact pointer"). This is what enables a
  **rename**: supply the `id` and a new `headers.name`; identity stays stable while the name
  changes.

Concrete conflict cases:

| Case | Outcome |
| --- | --- |
| `id` + changed `headers.name` | **Rename** — name updated on the same resource (`Update`). |
| `id` whose resource has a different schema | **Reject** — `ResourceTypeMismatchError` in domain code, mapped to `SchemaMismatch` in the facade. |
| `id` resolving to a resource in a different account | **Not found** — `ResourceIDNotFoundError` (account-scoped lookup; existence not leaked). |
| `headers.account` targeting an account the caller may not use | **Reject** — `AccessError::Unauthorized` ([§7](#7-account-resolution--authorization)). |
| Rename target name already taken (same account+schema) | **Reject** — the unique index fails the update, reported as an internal error. |
| Create whose name another writer takes first | **Update** of the resource that writer created: the apply runs once more ([§9](#9-services-kamu-resources-services)). A [generated name](#generated-names) contains the new ID, so no other writer holds it. |
| Update by name where another account has the same name | **No conflict** — the account disambiguates; each `(account, schema, name)` is independent. |
| Apply re-using the name of a resource being deleted | **Create** — the resource being deleted gave up its name. The outcome carries a `replaces_resource_being_deleted` warning naming its id. |
| Apply re-using the name of a deleted resource | **Create** — the deleted resource gave up its name when its deletion was requested. No warning, unlike one still being deleted. |
| A [spec change](#spec-changes) the type does not allow | **Reject** — `ResourceSpecChangeRejectedError`, an `ImmutableFieldChanged` rejection. |
| `id` of a resource being deleted | **Reject** — `ResourceDeletionInProgressError`, a `LifecycleRuleConflict` rejection. |
| `id` of a deleted resource | **Not found** — `ResourceIDNotFoundError`, although reads by id find it. |
| Apply with no real change | **`Untouched`** — no generation bump, no events, no reconcile. |

Note names are normalized to lowercase on write, so case-only differences are not distinct names.

### Generated names

A manifest may omit `headers.name` (`name: null` counts as omitted; an empty name is invalid for
every type). The name of `ResourceHeadersInput` stays optional up to the planner, and events and
stored headers always have one.

| Manifest | Outcome |
| --- | --- |
| `id`, no `name`, any type | The resource keeps its name. |
| Neither `id` nor `name`, of a type with `DeclarativeResource::GENERATES_NAMES` | **Create** as `<type>-<id>`, the short name of the type in lowercase and the new ID, as ODF recommends. |
| The same, planned | **Create** named after the plan's ID, with `name_pending` set and no name in the `after` document: the apply allocates another ID. |
| Neither `id` nor `name`, of any other type | **Reject** — `InvalidHeaders` (`ResourceHeadersValidationProblemCode::MissingName`). ODF lets the node generate it; these types do not. |

- **A generated name is unique,** as the ID is: no other resource, live or deleted, holds it. A
  manifest giving a name of that form takes it like any other, so an apply that finds its
  generated name taken fails with an internal error.
- **Applying without a name is not idempotent.** A repeated apply, such as after a lost response,
  creates another resource.

---

## 9. Services (`kamu-resources-services`)

This crate turns the domain traits into running code. Module layout: `services/`, `use_cases/`,
`controllers/`, `crud_dispatchers/`, `message_handlers/`, `event_stores/`,
`resources/`, `resource_extension_schemas/`, `testing/`.

**Supporting services:**

- **`ResourcePersistenceService<R>`** — commits aggregate changes as events + snapshot (`create`,
  `save`, and `save_many` for one batch).
- **`ResourceLifecycleService<R>`** — the lifecycle transitions, each joining the caller's
  transaction ([Lifecycle service](#lifecycle-service)).
- **`GenericResourceQueryService`** (impl `GenericResourceQueryServiceImpl`) — descriptor-agnostic
  queries (allocate UID, find by name, search identities) delegating to `ResourceRepository`.
- **`TypedResourceQueryService<R>`** — type-safe queries for a single type.
- **`SimpleResourceReconciler<R>`** — the per-type callbacks of a type whose reconciliation and
  cleanup each fit in one step (implemented in the type's crate): `reconcile` drives the resource
  toward its spec, and `cleanup` removes what it built before the deletion completes
  ([(c) Deletion](#c-deletion)).
- **`SimpleResourceController<S>`** — the type's main
  [lifecycle controller](#resource-controllers). `S` is a `SimpleResourceControllerSpec` marker
  type in the type's services crate that names the resource type and the controller, which the
  component's consumer and startup metadata need as constants. It runs the reconciler and
  records the outcome through the lifecycle service; each of its transactions is a `transaction!`
  block in the method that runs the phase ([(b) Reconciliation](#b-reconciliation),
  [(c) Deletion](#c-deletion)).

**Who writes a resource.** An aggregate is replayed from the type's event store with
`EventSourcedResource::load` or `load_many`, and saved through `ResourcePersistenceService<R>`,
which also keeps the `resources` snapshot row in step. That service is internal to
`kamu-resources-services`; its `testing` module exports it for tests. Every other crate reads a
resource as its state (`R::ResourceState`) through the query services, and changes it through the
use cases and `ResourceLifecycleService<R>`, which also return state, never the aggregate. A write
outside them would skip their checks and lifecycle messages.

The compiler does not close every path: the event store is resolvable from the catalog, and
`AggregateAccess::aggregate_mut` with `Aggregate::save` would append events directly, leaving the
snapshot row behind. Saving a resource any other way is a review finding, not a compile error.

**Two-phase apply.** `ApplyResourceUseCase<R>` separates *planning* (validate, diff, decide
create/update/untouched, without writing) from *application* (persist + publish)
([`use_cases/apply_resource_use_case.rs`](/src/domain/resources/domain/src/use_cases/apply_resource_use_case.rs)):

```rust
pub trait ApplyResourceUseCase<R: EventSourcedResource>: Send + Sync {
    async fn plan(&self, params: ApplyResourceParams<R>)
        -> Result<ApplyResourcePlanningDecision<R>, ApplyResourceUseCaseError<R>>;
    async fn apply(&self, params: ApplyResourceParams<R>)
        -> Result<ApplyResourceApplicationDecision<R>, ApplyResourceUseCaseError<R>>;
}

pub enum ApplyResourcePlanningDecision<R> { Planned(ApplyResourcePlan<R>), Rejected(ApplyResourceRejection) }
pub enum ApplyResourceApplicationDecision<R> { Applied(ApplyResourceResult<R>), Rejected(ApplyResourceRejection) }
pub enum ApplyResourceAction { Create, Update, Untouched }
pub enum ApplyResourceOutcome { Created, Updated, Untouched }
```

The `--dry-run` path uses `plan`; a live apply uses `apply`. A read-modify-write caller uses
`apply_with_precondition`, passing the state it read (`ApplyResourcePrecondition::Absent` or
`Generation(n)`). If the stored resource no longer matches, the apply fails with
`ConcurrentModification`. The planner checks the generation of the loaded aggregate, and saving
checks that no event was appended since, so the check and the write are atomic.

**Generic components.** Every per-type service is one generic `dill` component instantiated per
resource type: `ApplyResourceUseCaseImpl<R>`, `RequestResourcesDeletionUseCaseImpl<R>`,
`ResourceLifecycleServiceImpl<R>`, `ResourcePersistenceServiceImpl<R>`,
`TypedResourceQueryServiceImpl<R>`, `ResourceEventStoreBridge<R>`, and the dispatchers below.
`register_resource_service_layer::<S>` registers them with `SimpleResourceController<S>`;
`register_resource_service_layer_without_controller::<R>` registers them alone.
`ApplyResourceUseCaseImpl<R>`
([`use_cases/apply.rs`](/src/domain/resources/services/src/use_cases/apply.rs)) strings the steps
together: `ApplyResourcePlanner` finds the existing resource and
[prepares the spec](#preparing-a-spec), the use case places it and checks access, the planner plans
and `ApplyResourcePlanExecutor` executes. The resource is loaded once for all of them: a resource
updated or deleted by another writer since then fails the save with `ConcurrentModification`, so a
spec is never saved over one it was not prepared against. A create that loses its given name to
another writer runs all of them once more, as the spec was prepared without the one that writer
stored; losing again is an internal error. A [generated name](#generated-names) cannot be lost.

**Dispatchers + registry.** The service layer of each type registers `ResourceCrudDispatcherImpl<R>`
and `ResourcePresentationDispatcherImpl<R>`. Lookup is by schema metadata through `dill` — the registry
key is `ResourceDispatcherMeta`, the schema as a `&'static str` read from
`ResourceSchemaProvider::SCHEMA_STR`. Services do **not** hold a `dill::Catalog` to do this: they inject
**`ResourceDispatcherFactory`**, which encapsulates all catalog/builder interaction
([`crud_dispatchers/resource_dispatcher_factory.rs`](/src/domain/resources/services/src/crud_dispatchers/resource_dispatcher_factory.rs)):

```rust
pub struct ResourceDispatcherFactory { /* holds the catalog it was resolved from */ }

impl ResourceDispatcherFactory {
    // (1) By schema (from a parsed manifest `$schema`) — a miss is a user error.
    pub fn crud_dispatcher(&self, schema: &str)
        -> Result<Arc<dyn ResourceCrudDispatcher>, GetResourceCrudDispatcherError>;

    // (2) By a schema already known valid (stored snapshot, or an already-resolved selector) —
    //     a miss is a data-integrity catastrophe, so it is an InternalError (→ 500), never a user error.
    pub fn crud_dispatcher_for_trusted_schema(&self, schema: &str)
        -> Result<Arc<dyn ResourceCrudDispatcher>, InternalError>;

    // (3) Spec view — absence is normal (types with no sensitive fields).
    pub fn spec_view_dispatcher(&self, schema: &TypeUri)
        -> Option<Arc<dyn ResourceSpecViewDispatcher>>;

    // (4) Every registered presentation dispatcher (callers index by schema).
    pub fn presentation_dispatchers(&self)
        -> Result<Vec<Arc<dyn ResourcePresentationDispatcher>>, InternalError>;
}
```

The CRUD lookups find exactly one dispatcher; zero → `NotFound`, more than one → `InternalError`.
The distinction between (1) (fresh, unvalidated input → user error) and (2) (schema the system itself
produced → a miss means corrupt storage/registration, i.e. `InternalError`) is the point of having
both.

**Why a factory, and why it caches nothing.** Dispatchers are `Transient` and their dependencies
(use cases, query services) are transaction-scoped, so a dispatcher must be constructed against the
*current* catalog — caching one in a longer-lived scope would pin stale transaction-bound services.
The factory is therefore `Transient` and injects the catalog **by value**, which is the only scope
`dill` permits for that. This works because `dill` resolves builders against the catalog the
resolution *started from*: a factory injected into a component built from a transaction-chained
catalog carries that chained catalog, so the dispatchers it builds see the transaction.

Outbox consumers pass the catalog explicitly: `ConfigurationDatasetLifecycleMessageConsumer`
receives the per-message transaction catalog as a *method argument*, and a component-held catalog
would be the wrong one there. It calls the static
`*_in` methods of
[`ResourceDispatcherFactory`](/src/domain/resources/services/src/crud_dispatchers/resource_dispatcher_factory.rs).

**Message handler** (an outbox consumer — see [§13](#13-data-flow-walkthroughs)):
`AccountLifecycleMessageConsumer`. The resource lifecycle messages go to each type's
[controller](#resource-controllers).

**DI registration** — [`dependencies.rs`](/src/domain/resources/services/src/dependencies.rs) is the
single place where this crate's `dill` catalog components (base query services, the cross-type use
cases, and the outbox message consumers) are registered. Per-type use cases and dispatchers are
registered separately by the type's own crate (see [§14](#14-concrete-resource-types-kamu-configuration)).

**Extension-schema registry.** Each label/annotation/condition schema is a marker type implementing
`ResourceExtensionSchemaSpec` (its value type, schema ID, kind, document, applications and condition
metadata), registered as `ResourceExtensionSchemaDispatcherImpl<S>`, a `ResourceExtensionSchemaDispatcher`
found through the same dill metadata pattern as CRUD dispatchers. `ResourceExtensionSchemaRegistry`
is a singleton that collects every registered dispatcher when it is first resolved. It parses
const-friendly metadata into runtime records, checks duplicate schema IDs and short-name conflicts,
requires condition metadata (`ResourceConditionSchemaMeta`: whether messages carry the value) on
exactly the condition schemas, and precomputes lookup indexes by URI plus short-name precedence
tiers (exact resource type → versioned context → context → any resource).
`ResourceExtensionSchemaResolver` sits on top of the registry: exact URI keys are strict (unknown /
wrong-kind / inapplicable URIs reject), while unresolved short names are preserved as free-form
extension keys with warnings. For registered labels and annotations the resolver also validates the
JSON value through the schema dispatcher and rewrites the key to the canonical schema URI before
headers are converted into maps. `ResourcePersistenceServiceImpl<R>` delegates to
`ResourceDurableStateValidator` before create/save repository/event-store writes. It checks only the
entries the write adds or changes, compared with the aggregate's stored state, so a schema change
never blocks a write that leaves an entry alone, the deletion that removes it included. Registered
label/annotation URIs and all condition URIs must resolve, apply to the resource schema, and
validate through their dispatcher; registered short aliases are rejected as noncanonical durable
state; unknown short label/annotation names remain free-form. Each added or changed condition must
also fit its registration's size limit ([Condition size limits](#condition-size-limits)); loading
never checks it. The validator reports `ResourceDurableStateValidationError`, composed from existing
domain errors such as `ParseResourceSchemaError`, `ResourceExtensionResolutionError`, and
`ResourceExtensionValueError`. Persistence carries it as
`ResourcePersistenceError::InvalidDurableState`; public use-case boundaries translate that into an
internal error because user-authored paths should have been rejected earlier. Label indexing and
filtering are implemented — see [§10](#10-facade-kamu-resources-facade) for the resolved-filter tree
and the AND-only evaluation boundary.

### Lifecycle service

Reconciliation and deletion transitions go through
[`ResourceLifecycleService<R>`](/src/domain/resources/domain/src/services/resource_lifecycle_service.rs).
Each transition loads the resource, checks the caller's expectations, applies the aggregate
transition, persists its event and posts the matching lifecycle message. It returns the state the
transition left (`R::ResourceState`), so a caller cannot change the aggregate past it:

| Method | Transition | Message |
| --- | --- | --- |
| `begin_reconciliation(id, expected_status_generation?)` | `Reconciling`, observed generation recorded; nothing when no reconciliation is needed | `StatusUpdated` |
| `complete_reconciliation(id, expected)` | `Ready`, reconciled generation recorded | `StatusUpdated` |
| `fail_reconciliation(id, expected, error)` | `Failed` or `Degraded`, `ReconciliationError` | `StatusUpdated` |
| `request_deletion(ids)` | `Deleting` | one `DeletionRequested` for the batch |
| `complete_deletion(id, expected_status_generation?)` | `Deleted`, purge deadline set ([Retention](#retention)); nothing when no cleanup is awaited | `Deleted` |
| `record_cleanup_failure(id, expected_status_generation, error)` | stays `Deleting`, `ReconciliationError{code: cleanup-failed}`; nothing when no cleanup is awaited | `StatusUpdated` |
| `update_conditions(id, expected_status_generation, patch)` | the named conditions set or removed ([below](#condition-patches)) | `StatusUpdated` |

- **Every status write is announced.** A transition that records a `StatusUpdated` event posts a
  `StatusUpdated` message in the same transaction; a write that leaves the status as it was records
  and posts nothing. The message names the resource by ID, schema and headers, carries the status
  fields other than the conditions, and lists every changed condition: `Set` with the new value when
  the condition's registration marks it as carried, `SetEmpty` otherwise, or `Removed`.
  It leaves out the spec and the conditions, so a large condition never travels with it, and
  consumers that need a transition read it from the message, which reaches them even when the
  resource is gone by then. `ReconciliationError` is carried.

- **It joins the caller's transaction.** The service is resolved from the transaction catalog and
  never opens a transaction, so a caller can commit a transition together with writes of its own.
  A rolled-back transaction leaves neither the event nor the message behind. The use cases and the
  simple controller of [§13](#13-data-flow-walkthroughs) call it inside the transactions they
  own.
- **A changed resource is a concurrent modification.** A reconciliation outcome expects the
  generation and status generation it started from (`ResourceVersion`). A deletion request, a
  newer generation or another status writer since then fails it with
  `ResourceLifecycleTransitionError::ConcurrentModification`, the same error as a save that lost a
  race to another writer, and logs which of them it was. Every caller handles the cases alike:
  it reads the resource again and decides from its current state.
- **Only a deletion request takes a batch,** as a command deletes many resources with one message.
  Controllers process one resource at a time, so every other transition takes one.
- **Completing a deletion may ignore the status.** `complete_deletion` takes an optional
  expected status generation. `SimpleResourceController` passes none, so a status written during
  the cleanup does not hold the completion back.
- **One generic component**, `ResourceLifecycleServiceImpl<R>`, registered with the rest of the
  type's service layer.

### Condition patches

Several writers can share the status of one resource, each owning some of its conditions. They
write through `update_conditions`, which sets or removes the conditions a
`ResourceConditionsPatch` names and leaves the others as they are, so no writer erases another's.

1. **Status generation.** The patch expects the `statusGeneration` its writer read; a stale one fails
   with `ResourceConditionUpdateError::ConcurrentModification`.
2. **The patch.** A patch sets typed conditions only (`ResourceConditionsPatch::set` takes an
   `odf::metadata::resources::ResourceConditionType`), so a value is valid by construction and is
   never parsed from JSON here. A set condition must be registered for the resource type.
   `ReconciliationError` and `CreationProvenance` belong to the framework and cannot be patched
   (`FrameworkOwned`). A removed condition needs no registration, so one whose schema is gone can
   still be removed. A set condition must fit its size limit
   ([below](#condition-size-limits)), or the patch fails with `TooLarge`. A failure is
   `InvalidPatch`.
3. **Nothing changed.** A patch that only repeats the current values records and posts nothing.
4. **The type's rules.** `ResourceStatusRules::validate_status_change` sees the old and new status
   and may reject the change (`Rejected`): schemas check values, this checks transitions and
   combinations of conditions.
5. **The write.** One `StatusUpdated` event, announced by a `StatusUpdated` message as every status
   write is. Every status event stores the whole status, so each condition has a size limit, and
   the event store also refuses a whole status event over `RESOURCE_STATUS_EVENT_MAX_SIZE`
   (256 KiB of JSON) as an internal error. A patch is accepted while the deletion is in progress, so a
   writer can still record an outcome, and rejected once the resource is deleted.

A type can also start every new resource with conditions of its own
(`ResourceStatusRules::initial_conditions`), recorded in the `Created` event. They are checked
against their schemas as any persisted condition, but not against the type's status rules, which
apply to patches.

### Condition size limits

A condition's value is copied into every later status event of its resource, so each registered
condition schema bounds it: `ResourceConditionSchemaMeta::max_serialized_size`, in bytes of compact
JSON, or `RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE` (16 KiB) when the schema declares none.
`ResourceConditionSchemaMeta::check_serialized_size` measures a value and fails with
`ResourceConditionTooLargeError`, naming the condition, its size and the limit.

| Write | Checked by | Failure |
|---|---|---|
| A condition patch | `update_conditions`, before anything is written | `InvalidPatch(TooLarge)` |
| Every save, initial conditions and framework writes included | `ResourceDurableStateValidator`, for added or changed conditions | `InvalidDurableState(ConditionTooLarge)`, an internal error at the use-case boundary |

- **Never on load.** A stored value over a later, lower limit still loads, and the resource still
  takes patches of its other conditions: only changed entries are checked.
- **Built-in limits.** `ReconciliationError` 8 KiB (`RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE`),
  with its message truncated to fit; `CreationProvenance` 4 KiB. A registered limit of 0 fails the
  registry's construction.

**Condition ownership.** Each type documents which writer owns which of its conditions. For
`VariableSet`, `SecretSet` and `Storage` the framework writes their only conditions,
`ReconciliationError` and `CreationProvenance`, and nothing patches conditions. `Task` has several
of its own, with different writers ([task-resources.md](task-resources.md#2-task-resource)).

### Resource controllers

A **`ResourceController`** answers one question for one resource: what is the next step? Its
`process(id)` does that step through the [lifecycle service](#lifecycle-service), in short
transactions it opens itself. It is idempotent and level-triggered: it reads the current state
and does nothing when nothing is due, so a second call, a call for an outdated message, or a call
after a crash is safe. A problem of the resource itself is recorded in its status and is not an
error.

Every resource type has one controller: `VariableSet`, `SecretSet` and `Storage` use the
`SimpleResourceController<S>` that their service layer registers
([How reconciliation is scheduled](#how-reconciliation-is-scheduled)). A type that brings its own
controller registers its service layer with
`register_resource_service_layer_without_controller::<R>` instead, as `Task` does with its
`TaskController` ([task-resources.md](task-resources.md#3-task-controller)).

**Two ways in.** The simple controller is one component bound three ways
([`controllers/`](/src/domain/resources/services/src/controllers/)):

| Binding | When it runs | What it processes |
| --- | --- | --- |
| `MessageConsumerT<ResourceLifecycleMessage>` | for each lifecycle message, delivered by the outbox agent | the resources of its type the message names (`resource_ids_to_process`) |
| `InitOnStartup` | once at startup, after the outbox startup job and before messages are delivered | every resource of its type not reconciled or pending deletion (`UnsettledResourcesScan`) |
| `ResourceController` | from both of the above, and from tests | one resource |

The consumer is `TransactionalSelfManaged`, so `process` opens its own transactions, and starts
at `InitialConsumerBoundary::Latest`: the resources that existed before it are the startup scan's
work, not the history's. The scan depends on the outbox startup job
(`JOB_MESSAGING_OUTBOX_STARTUP`), which records where a new consumer starts, so a write that
commits during startup is either seen by the scan or delivered as a message. Its name and the startup job's are the spec's `NAME`, which is persisted
([gotchas](#17-extension-points--gotchas)).

**Which messages matter.** `Applied` and `DeletionRequested` name resources with work to do;
`Deleted` and `Purged` name none. The simple controller ignores `StatusUpdated`: reacting to status
updates, its own included, would retry a failed reconciliation on every record of its failure. A
controller that acts on status must tell its own status writes from other writers'.

**Interrupted steps are redone at once.** When another writer changes the resource during a step
(a new generation, a deletion request, a status write, any concurrent modification), the step's
outcome is not recorded, and `process` reads the resource again and does its next step. A status
write therefore cannot leave a resource `Reconciling`, although its message is ignored. After
10 interrupted steps in a row, `process` returns an error. The loop is
`ConflictRetry::run`, which a controller of its own, such as the `Task` controller, uses too.

**The startup scan** pages through `find_unsettled_resource_ids`
([Unsettled resources](#unsettled-resources)), one transaction per page, and processes each
resource outside it. It finds what no message brings: resources created before the controller, a
step a crash interrupted, a failure that stopped the consumer. A resource that fails again is
logged and does not stop the startup.

**What `process` returns:**

| Case | Returns | What brings the resource back |
| --- | --- | --- |
| Reconciled, or nothing due | `Ok` | its next change |
| Purged since its message was posted, such as by a consumer that fell behind | `Ok` | — |
| A non-transient reconcile failure | `Ok`, with the failure in the status | a new spec |
| Interrupted by another writer | what the step redone on the current state returns | — |
| A transient reconcile failure, a failed cleanup, a storage error, 10 interruptions in a row | `Err` | the next startup scan |

An error fails the outbox consumer: the agent stops delivering to it until the process restarts
([outbox.md](outbox.md#54-failures)), so the messages of its type wait. Other consumers, other
controllers included, keep going.

**Completing the work on demand.** The CLI, after a command, the e2e API server, after a mutating
request, and the test harnesses deliver the outbox until no message is left
([`BackgroundWorkFinalizer`](/src/utils/background-agent-host/src/background_work_finalizer.rs)).
That runs the controllers on every message the command posted, and on the messages their own
writes post. With an immediate outbox there is nothing left to deliver. After a CLI command it also
runs one batch of each [housekeeping job](#purge)
([background-agents.md](background-agents.md#finalizing-background-work-without-agents)).

**Limits.**

- Nothing wakes a controller at a time: a step that must wait, such as a retry after a transient
  failure, waits for the next message about the resource or the next start.
- A resource whose transient failure persists is retried once per start, and stops its
  controller's consumer each time.

**Rejected approaches.**

| Approach | Why |
| --- | --- |
| A controller runtime: loops per controller, bookkeeping rows per resource, retries with backoff and deadlines | Much more machinery than the simple controllers need; the outbox already delivers each change, and the startup scan covers what it does not |
| Skipping a message whose resource is newer than the message | `process` reads the current state anyway: an outdated message costs one read and finds nothing due |
| Reacting to `StatusUpdated` in the simple controller | Each failure record is a new status message, so a failed reconciliation would retry forever |

---

## 10. Facade (`kamu-resources-facade`)

`ResourceFacade` is the **single API seam** every caller uses. It hides the per-type generics behind
descriptor-keyed dispatch and gives local/remote symmetry. Selected signature
([`facade/resource_facade.rs`](/src/domain/resources/facade/src/facade/resource_facade.rs)):

```rust
#[async_trait]
pub trait ResourceFacade: Send + Sync {
    async fn list_supported_resource_types(&self) -> Result<Vec<ResourceTypeDescriptor>, ...>;
    async fn summary(&self, request: ResourcesSummaryRequest) -> Result<ResourcesSummary, ...>;

    // Ref-keyed reads and deletes take ODF `ResourceRef`s: each ref carries its
    // own account and type, so one batch can span both. These exist ONLY in
    // batch form — a single-resource call is a one-element vec.
    async fn get(&self, resource_refs: Vec<ResourceRef>, spec_view: SpecViewOpts, visibility: ResourceVisibility)
        -> Result<BatchResourceResponse<Resource, ResourceLookupProblem>, ...>;
    async fn get_handles(&self, resource_refs: Vec<ResourceRef>, visibility: ResourceVisibility)
        -> Result<BatchResourceResponse<ResourceHandle, ResourceLookupProblem>, ...>;
    async fn render_manifests(&self, resource_refs: Vec<ResourceRef>, format: ResourceManifestFormat, spec_view: SpecViewOpts, visibility: ResourceVisibility)
        -> Result<BatchResourceResponse<RenderResourceManifestResult, ResourceLookupProblem>, ...>;

    // Listing is two methods sharing ONE request type (`selectors`, `visibility`,
    // `pagination`); only the response differs. Both return `{ items, total_count }`,
    // the count only if `with_total_count` asks for it.
    async fn search(&self, request: SearchResourcesRequest) -> Result<SearchResourcesResponse, ...>;
    async fn search_handles(&self, request: SearchResourcesRequest) -> Result<SearchResourceHandlesResponse, ...>;

    // Apply is the one family that KEEPS a scalar form, because there the
    // scalar is the primitive and the batch is a loop over it — see below.
    async fn plan_apply_manifest(&self, request: ApplyManifestRequest) -> Result<ApplyManifestPlanningDecision, ...>;
    async fn apply_manifest(&self, request: ApplyManifestRequest) -> Result<ApplyManifestApplicationDecision, ...>;
    async fn plan_apply_manifests(&self, request: ApplyManifestBatchRequest)
        -> Result<ApplyManifestBatchResponse<ApplyManifestPlanningDecision>, BatchResourceError>;
    async fn apply_manifests(&self, request: ApplyManifestBatchRequest)
        -> Result<ApplyManifestBatchResponse<ApplyManifestApplicationDecision>, BatchResourceError>;

    // Each success carries the id and the phase when the response was made:
    // `Deleting`, or `Deleted` once the controllers cleaned up
    async fn delete(&self, resource_refs: Vec<ResourceRef>)
        -> Result<BatchResourceResponse<ResourceDeletion, ResourceLookupProblem>, ...>;
}
```

**The caller chooses which resources names and searches see** ([visibility](#repository)). The CLI
and GraphQL default to `IncludeDeleting`, so a cleanup that is slow or stuck shows. A search then
returns a live resource and those being deleted that had its name, but a ref by name finds the live
one alone, and those being deleted only when the caller may read no live one: reusing a name does
not make it ambiguous. With `IncludeDeleted` and `DeletedOnly` a ref by name finds every match: each
is a success at the same `request_index`, the live resource first. A ref by id finds a resource in
any state; only `DeletedOnly` hides live ones from it.

`delete` takes no visibility: a name finds the live resource only, a resource being deleted is
deleted again by its id, and a deleted one is not found. Deleting again posts the message again,
which retries a failed cleanup ([(c) Deletion](#c-deletion)).

**The spec of a deleted resource is not revealed.** With `SpecViewOpts::REVEALED` a deleted resource
whose type has a spec-view dispatcher is a `ResourceLookupProblem::DeletedNotRevealed`; a live
resource sharing its name is revealed beside it, so one `request_index` may have both a success and
a problem. The encrypted spec stays readable.

**The two families are deliberately asymmetric about which form is the
primitive.** Ref-keyed reads and deletes (`get`, `get_handles`,
`render_manifests`, `delete`) exist only in batch form: the batch pipeline —
group refs by `(account, schema)`, resolve ids per group, merge back by
`request_index` — *is* the primitive, so a scalar method would be a second
implementation of the same contract, kept honest only by tests.

Apply keeps its scalar form because there the scalar *is* the primitive:
`plan_apply_manifests`/`apply_manifests` are loops over
`plan_apply_manifest`/`apply_manifest`, and the per-item transaction boundary
belongs to the caller — the CLI's `--continue-on-error` path opens one
transaction per manifest — not to the facade.

**Selectors & view modes:**

```rust
// Both *are* the ODF types — plain re-exports, not local twins. A `ResourceRef`
// is exact and names one resource; a `ResourceSelector` carries a SQL LIKE
// pattern and matches zero or many.
pub type ResourceRef      = odf::metadata::resource::ResourceRef;
pub type ResourceSelector = odf::metadata::resource::ResourceSelector;

pub struct ResourceRef      { pub account: Option<ResourceOwnerRef>, pub id: Option<ResourceID>,
                              pub did: Option<Did>, pub r#type: Option<TypeRef>,
                              pub name: Option<ResourceName> }
pub struct ResourceSelector { pub account: Option<ResourceOwnerRef>, pub id: Option<ResourceID>,
                              pub did: Option<Did>, pub r#type: Option<TypeRef>,
                              pub name: Option<String> /* LIKE pattern */,
                              pub labels: Option<...> }
pub enum   ResourceManifestFormat { Json, Yaml }
pub struct SpecViewOpts { pub revealed: bool /* default: false */ }
```

Every field of both types is optional *structurally*, so one selector can span
every type and account. Several selectors act as a logical **OR**; an empty list
matches nothing. For a **ref** the optionality is narrower than the struct
suggests: `validate_ref` requires an `id`, or a `name` together with its `type`
(see [§10](#10-facade-kamu-resources-facade)) — the constraint is semantic
and ODF cannot express it in JSON Schema, which is why the fields stay
`Option`.

Field order follows ODF (`account, id, did, type, name`), which the generated serde proxy and
flatbuffers table also follow.

`did` is forward-reserved in ODF for when datasets and accounts become resources. No repository can
resolve by it, so it is **rejected rather than ignored** on both types — `validate_ref` for a ref
and `validate_selector` for a selector. Silently dropping it would return a *wider* result set than
was asked for, with no way for the caller to tell.

**The batch pipeline: group, resolve, merge.** Every ref-keyed call runs the same three-stage
shape. `group_refs_by_target` — the shared front half of all three pipelines (`get_handles`,
`resolve_multiple_resource_views`, which serves both `get` and `render_manifests`, and `delete`) —
resolves each ref's account and schema, then splits the batch into `(account, schema)` groups
(`local/helpers/batch_grouping.rs`). The services underneath are scalar in both dimensions, so a
batch spanning either must be issued as one call per combination; each group is still *batched*
internally, so an N-name group stays a single query and only the number of distinct pairs
multiplies round trips. Accounts are compared **after** resolution, so one account spelled by id in
one ref and by name in another lands in a single group. Groups come back in first-appearance order,
and each carries the originating `request_index` values so results merge back into the caller's
ordering.

The stage also fixes where a failure lands. An unresolvable account or an **unknown named** type
fails the *whole* call — both are addressing errors in the request. A name that resolves to nothing
is different: that is a lookup against stored data, so it is that one ref's per-item problem,
returned alongside the groups.

**A ref by name must carry its type.** ODF's uniqueness key is `(account, type, name)`, and
resources of *different* types may share a name under one account, so a bare name is not an
identifying key — it would resolve uniquely only by accident of what happens to be stored, and
would start failing the moment a second type reused the name. RFC-018 § References says the same
from the other side: a resource is referenced by ID, by DID, or by *type, name and the optional
owning account* — name never stands alone. `validate_ref` therefore rejects `type: None` together
with a `name` (`UnsupportedSelectorFieldError::UntypedName`), and `resolve_ref_schema` does no
cross-type name search: a type-less ref must carry an `id`, which is self-identifying and whose
stored row already records its schema.

This is the **search vs. pointing** line, and it is the whole ref/selector distinction. A
*selector* asks which resources match: zero or many are valid answers, and a type-less selector
legitimately spans every type (RFC-018 § Selectors). A *ref* names exactly one resource, so it must
be unambiguous by construction rather than by luck. Note this is a constraint on *addressing*, not
on searching across types — see the CLI's `%/<name>`, which keeps working precisely because it is a
search (§ 12).

A `ResourceRef` may carry **both** an `id` and a `name`. ODF does not define this case for refs: it
keeps the `name` in handles only for readability, and in a manifest an `id` with a `name` means a
rename. Kamu treats the pair in a ref as a *consistency assertion* rather than two lookups: the
`id` is the authoritative half the lookup uses, and the `name` is verified against the resolved
resource. If they disagree the entry fails with a `NameMismatch` problem (RF-170) — otherwise
pairing one resource's id with another's name would read, render, or delete the resource the `id`
names while the caller believes they addressed the one they spelled out. The cost is that a stored
ref with both fields stops resolving once its target is renamed.

The fields *within* one selector are a **conjunction**, but the repository's per-type rows are
OR'd — so a selector narrowing by more than one of `id` / `name` cannot be expressed as rows
without widening the match, and is rejected as `SelectorNarrowsBySeveralModes`. Unlike the
`AnyType*` limits, this one is not a property of `ResourceScope::AnyType` and survives the
per-row-type stage.

Batch operations return `BatchResourceResponse<T, E>` with positional `successes` / `problems`
(each tagged by `request_index`) — so a partial batch reports per-item outcomes.

`plan_apply_manifests` / `apply_manifests` are the exception: they return
`ApplyManifestBatchResponse<D>` and are all-or-nothing, not partial-batch. The
whole batch is one transaction — the first item that is individually
rejected or fails stops processing and rolls back everything, including
earlier items in the same call that would otherwise have succeeded.
`ApplyManifestBatchResponse::items` reports only the items actually
processed before the stop (positionally tagged by `request_index`, `Ok(D)`
or `Err(ApplyManifestError)`); `rolled_back_successes` separately lists the
indexes of items that individually succeeded but were rolled back, which the
local facade always leaves empty (it can report each item's true
pre-rollback outcome in `items` instead) but the remote GraphQL facade
populates when the rollback is forced through a transport-level error and
the normal per-item `data` is unavailable (see `GqlError::gql_extended` /
`extensions.batch` in `ResourcesMut::apply_manifests`).

**Implementations:**

- **`LocalResourceFacadeImpl`** — resolves account → resolves selector name/alias to a
  schema and UID/snapshot → looks up the per-type dispatcher via `ResourceDispatcherFactory` →
  calls it. Holds a `ResourceDispatcherFactory`,
  a `ResourceAccountResolver`, `GenericResourceQueryService`, and
  `ResourceExtensionSchemaResolver`. For `plan_apply_manifest` / `apply_manifest`, the shared
  preparation step parses the manifest, resolves the account, resolves the CRUD dispatcher,
  canonicalizes and validates labels/annotations, replaces type names in owner references by
  schemas, collects header warnings, then builds
  `ResourceHeadersInput`; this is why plan/apply accept, reject, and warn identically.
- **`RemoteGraphqlResourceFacadeImpl`** — a `cynic`-based GraphQL client that issues the queries /
  mutations of a remote server (whose resolvers use a *local* facade there). It lives in the
  `kamu-adapter-resources-facade-graphql` crate: operations under
  [`cynic_api/operations/`](/src/adapter/resources-facade-graphql/src/cynic_api/operations);
  responses are mapped back to domain views/errors in
  [`outcome_mapper/`](/src/adapter/resources-facade-graphql/src/outcome_mapper).

**Registration** ([`dependencies.rs`](/src/domain/resources/facade/src/dependencies.rs)) adds
`ResourceAccountResolverImpl` and `LocalResourceFacadeImpl`. (The remote impl is constructed
on demand by the CLI for remote contexts — see [§12](#12-cli).)

**Label filtering** rides on the selectors themselves: each `ResourceSelector` carries an optional
`labels`, and there is **no** call-level label filter — search requests carry only `selectors`,
`owner`, `targets`, `visibility` and `pagination`, while the batch ref calls take a bare
`Vec<ResourceRef>`, which has no `labels` field at all. A uniform filter is just the case where every
selector carries the same labels; what per-selector labels add is two selectors filtering
*differently* in one call.

**→ [Resource label filtering](resources-label-filtering.md)** — the full path: resolution through
`ResourceExtensionSchemaResolver`, the AND-only evaluation boundary in `flatten_conjunction`,
per-row scope pairs, the `resource_labels_projection` table, and the known rebuild gap.

**Searching by owner and by target** are the call-level filters, since the ODF `ResourceSelector` has
no such fields. `SearchResourcesRequest.owner` narrows every selector to the resources that one
resource [owns](#owner-references). An owner given by ID may be in any state or gone; the rest of
the reference is checked only against a live resource with that ID. One given by name must be live,
whatever the visibility. The lookup covers the reference's account, by default the caller's,
whatever accounts the selectors name. A failed one is `ListResourcesError::OwnerLookup`.

`SearchResourcesRequest.targets` filters every selector: only the resources that
[work on one of the given datasets](#target-dataset) match. The framework does not look datasets up: a
facade takes the ones its caller has resolved (`ResourceSearchTargets`), the readable ones apart from
the IDs the principal may not read.

- The GraphQL resolver and `kamu list` resolve them with `ReadableDatasetsLookup`
  ([`readable_datasets_lookup.rs`](/src/infra/core/src/services/readable_datasets_lookup.rs)), from aliases,
  DIDs and patterns such as `alice/%`. For a remote context the CLI asks the node
  (`RemoteGraphqlResourceFacadeImpl::find_search_targets`). The remote facade then sends only IDs, and
  the node checks again which ones the caller may read.
- A pattern covers one account, the caller's own unless it names another, as a bare name does. One
  that matches nothing finds nothing.
- A selector naming no account then searches the accounts of the datasets' owners, where
  [placement](#per-type-guard-and-placement) puts the resources that work on the datasets.
- A dataset the principal may not read is the same as a missing one. By alias it is
  `ListResourcesError::TargetLookup`. By DID the search covers the caller's own account, so the
  owner of a deleted dataset still finds what worked on it. Such a DID together with datasets of
  other accounts fails the whole search, so it takes a search of its own.

---

## 11. GraphQL API

Files: [`adapter/graphql/src/queries/resources/`](/src/adapter/graphql/src/queries/resources)
and [`adapter/graphql/src/mutations/resources_mut/`](/src/adapter/graphql/src/mutations/resources_mut).
Every resolver delegates to `ResourceFacade`.

**Queries (`Resources`):** `supported_resource_types`, `summary`, `byRefs`,
`handlesByRefs`, `bySelectors` / `handlesBySelectors`, `renderManifests`. Each ref-keyed
query takes `[ResourceRefInput!]!` — there are no single-ref variants, matching the facade. The
`opts: SpecViewOptsInput` argument (`{ revealed: bool }`) maps to the facade's `SpecViewOpts`.
`visibility: ResourceVisibility! = INCLUDE_DELETING`, on the ref-keyed queries and on
`SearchResourcesInput`, maps to the domain enum.

**Mutations (`ResourcesMut`):** `apply_manifest(manifest, format, dry_run?)`,
`apply_manifests(manifests, dry_run?)`, `delete(resourceRefs)`. `dry_run` routes to
`plan_apply_manifest`, otherwise `apply_manifest`. `delete` requests deletion, and each
`ResourceDeleteSuccess` reports the `phase` the resource had when the response was made:
`DELETING`, or `DELETED` once its controllers cleaned up.

**Per-item lookup problems.** The ref-keyed queries and `delete` report per-entry failures through
the `ResourceLookupProblem` union: `ResourceIDNotFoundProblem`, `ResourceNameNotFoundProblem`,
`ResourceSchemaMismatchProblem`, `ResourceNameMismatchProblem`, `ResourceEmptyRefProblem`,
`ResourceUntypedNameProblem` and `ResourceDeletedNotRevealedProblem`. `ResourceUntypedNameProblem`
marks a ref that addressed by `name` without a `type`
([§10](#10-facade-kamu-resources-facade)); it is kept distinct from `EmptyRef` so a caller who did
supply a name is not told they supplied none. Over GraphQL such a ref is normally rejected earlier,
by the adapter's `validate_ref`, so the variant is what an *in-process* caller sees — the local
facade enforces the same rule rather than trusting the adapter to have done it.

**Outcome-union pattern.** *Domain/application outcomes* are modeled as unions: a resolver returns a
union of `Success` + typed `Problem` variants (account resolution, unsupported descriptor, validation
failures, …) so clients handle each expected case structurally rather than by parsing error strings.
This does **not** cover everything — authentication failures, authorization failures, server bugs,
and infrastructure failures still surface as ordinary GraphQL `errors`. Clients must handle both: the
typed `Problem` variants *and* transport-level GraphQL errors. The apply outcome
(`resource_apply_outcome_model.rs`) is the richest example of the union:

- `Success` → operation (`Created`/`Updated`/`Untouched`) + `before`/`after` (canonical manifest
  documents as JSON; `after` is non-null, `before` is null **iff** creating) + `warnings` +
  `namePending` ([Generated names](#generated-names)). Sent for a live apply as well as a
  dry run — see [Canonical manifest documents](#canonical-manifest-documents).
- `Rejection` → category (`ImmutableFieldChanged`, `BusinessValidationFailed`,
  `ReferencedObjectMissing`, `LifecycleRuleConflict`) + message.
- `ParseManifest`, `UnsupportedDescriptor`, `AccountResolution`, `InvalidHeaders`, `InvalidSpec` →
  structured validation/parse problems. Extension-schema resolution failures are reported as
  `InvalidHeaders` with `ResourceHeaderValidationProblemCode::ResourceExtensionSchema`.

These map directly from the domain views in
[`views/apply_manifest_views.rs`](/src/domain/resources/domain/src/views/apply_manifest_views.rs)
(`ApplyManifestPlan` / `ApplyManifestResult` / `ApplyManifestDocuments` /
`ApplyManifestDocumentSource` / `ApplyManifestRejection`).

**Label-filter transport.** `ResourceLabelFilterInput { entries: [ResourceLabelFilterEntryInput!]! }`
carries the filter, where each entry is `{ key: String!, value: JSON! }`. It appears **only** as
`ResourceSelectorInput.labels` — there is no call-level `labelFilter` argument on `bySelectors` or
`handlesBySelectors`. The ref-keyed `byRefs`/`handlesByRefs`/`renderManifests` queries and
the `delete` mutation take `[ResourceRefInput!]!` and carry no filter at all.

Both `bySelectors` and `handlesBySelectors` take the **same** `SearchResourcesInput`; only the
response shape differs (`ResourceListOutcome` vs `ResourceHandleListOutcome`). Two inputs would
have identical fields, so there is one.

**Listing takes a selector list.** `ResourceSelectorInput` mirrors the ODF `ResourceSelector`
(`account`, `type`, `id`, `name`, `labels`). Every field is optional; several selectors act as a
logical OR, which is what lets one call span resource types. A selector with no `type` spans every
type.

`account` is honoured per selector, so one call can span several accounts — the second headline
benefit of the ODF-shaped API. Naming an account you are not allowed to read denies the **whole**
call rather than dropping that selector (RF-105).

**Accounts live on the selectors, at one level only.** There is no call-level `account`:
beside `selectors`, `SearchResourcesInput` carries only `owner` and `visibility`, and a selector
naming no account resolves to the calling subject's own. A type-less selector may name one, which
is how an all-types listing is scoped to an account. Per-row mechanics are in
[resources-label-filtering.md](resources-label-filtering.md).

RFC-018 specifies no search-request type at all, so `SearchResourcesInput` is ours; accepting a
*list* of OR'd selectors is a deliberate extension, since the RFC names one type per listing call in
the path (`/<context>/<version>/<type>`) and scopes it with a single `?account=` argument
(§ REST API strategy). Keeping the account on the selector rather than beside the list follows ODF's
own `ResourceSelector` (§ Selectors), and means a request is read one way wherever it appears.

`labels` is honoured per selector, so one call can filter differently per type — the third headline
benefit of the ODF-shaped API, and the reason the repository's label pairs live inside the per-row
scope predicate. `did` remains the one field that exists on the wire but cannot be resolved; it is
rejected rather than ignored, so a caller learns their request was not what they asked for.

The wire is scalar where the repository is list-carrying: a batch of N ids arrives as N selectors and
`coalesce_selectors` folds them into one row. Two type-less selectors that narrow differently, or a
type-less selector mixed with typed ones, cannot be expressed as per-type rows and surface as
`UnrepresentableScopeError` (RF-106) — a limit of `ResourceScope::AnyType` carrying a single query
and a single account, which disappears once every row carries its own type.

Entries are a **list, not a map**, so a key repeated by the caller reaches the server intact and is
reported as a duplicate rather than one spelling silently winning — a map would collapse it in the
transport before the server could see it. Note this catches only *literal* repeats; equivalent
spellings of one key (short name vs canonical URI) collide later, during resolution.

Filter failures surface as a `ResourceInvalidLabelFilterError` union variant carrying a stable
`ResourceLabelFilterProblemCode` (`InvalidKey`, `ResourceExtensionSchema`, `NonStringValue`,
`DuplicateAfterCanonicalization`, `UnsupportedExpression`). The typed code — rather than a message
string — is what lets the remote facade **rebuild the same error the local facade raises**, which
is what makes the `contract_test!` local/remote pairs assert identical behavior on both transports.

The same `{code, message}` shape is used by `ResourceInvalidHeadersError`
(`ResourceHeadersValidationProblemCode`) and `ResourceAccountResolutionError`
(`ResourceAccountResolutionProblemCode`: `EmptySelector`, `AccountNotFoundById`,
`AccountNotFoundByName`, `SelectorMismatch`). Account resolution is worth calling out: it reports
only *selector* problems, never authorization. A caller denied access to another account's resources
is carried separately as `ResourceAccountAccessError` (`AnonymousSubject`, `Access`) and surfaces as
an ordinary GraphQL error, so "this selector does not resolve" and "you may not use this account"
stay distinguishable to clients. `ResolveManifestAccountError` composes these two rather than
listing their cases inline, which keeps the split in one place instead of re-derived per consumer.
The remote (cynic) client does mechanical mapping only: no alias resolution, validation, or
canonicalization happens client-side.

---

## 12. CLI

**Resource commands** (defined in [`/src/app/cli/src/cli.rs`](/src/app/cli/src/cli.rs), implemented
in [`/src/app/cli/src/commands/`](/src/app/cli/src/commands)). Note the user-facing subcommands are
the short, *unified* forms — `delete`/`get`/`list` serve both datasets and resources — while the
implementation files carry `_resource(s)_` names:

| Subcommand | Implementation file | Purpose |
| --- | --- | --- |
| `kamu apply` | `apply_command.rs` | Discover manifests (files/dir/stdin) and apply/plan them as a single all-or-nothing batch by default; `--dry-run`, `--recursive`, `--stdin`, `--continue-on-error`. |
| `kamu list` | `list_resources_command.rs` | List resources by type or `%` for all; renders Table/CSV/JSON/Parquet. `--include-deleted` adds deleted resources; a list of ids alone finds resources in any state. `--target` lists the resources working on the given datasets. `--watch` then prints what changes. |
| `kamu get` | `get_resource_command.rs` | Get resource(s) by selector(s); names or full manifest; `--spec`, `--revealed`, `--include-deleted`. |
| `kamu delete` | `delete_resources_command.rs` | Request deletion by selector(s), printing `Deleting` or `Deleted` per resource; `--force`, `--ignore-not-found`, `--dry-run`, `--wait`, `--timeout`. |

**Context commands** (manage which server/workspace resources target): `kamu context add` / `list` /
`check` / `use` / `delete`, and `kamu context api-resources` (list supported resource types for a
context).

`kamu context add` also **authenticates**, so registering a usable remote context is one command
rather than two. When no valid token is stored for the URL it starts the interactive browser login —
but only in an interactive terminal, so CI and scripts never block on a browser; there it falls back
to registering the context and warning. `--access-token`, `--password-login`/`--password` and
`--oauth-provider`/`--oauth-token` authenticate non-interactively regardless of TTY, and `--no-login`
skips authentication entirely. The login itself is not reimplemented: `kamu login`,
`kamu login oauth|password` and `kamu context add` all go through one seam,
[`odf_server::LoginFlowService`](/src/app/cli/src/services/odf_server/login_flow_service.rs), which
owns token lookup, validation, expiry-driven re-login and repository registration. Note the context
record stores the *resolved backend* URL while the login is keyed on the URL **as typed** — the same
frontend/backend split `kamu login` has always had.

**CLI-side services** ([`app/cli/src/services/resources/`](/src/app/cli/src/services/resources),
implementations under `impl/`):

| Service | Role |
| --- | --- |
| `ResourceFacadeFactory` | Returns the right `ResourceFacade` for a context — local for the workspace, or a `RemoteGraphqlResourceFacadeImpl` (with access token) for a remote context. |
| `ResourceManifestDiscoveryService` | Finds `.yaml`/`.yml`/`.json` manifests from paths/stdin (recursive optional). |
| `ResourceManifestExecutionService` | Reads a discovered manifest and calls `plan_apply_manifest` / `apply_manifest`. |
| `ResourceTypeLookupService` | Resolves a resource type by selector name/alias/raw string; caches `list_supported_resource_types` per context. |
| `ResourceSelectionSyntaxService` | Parses the `get`/`delete` selector grammar, and the value of `--owner`. |
| `ResourceLabelSelectorParser` | Parses `--label`/`-l` arguments into the wire-level `ResourceLabelFilterInput` (scanner + parser pair). Passes keys/values through verbatim — alias resolution and schema validation belong to the facade. |
| `ResourceSelectionResolutionService` | Expands parsed selectors into concrete targets via facade queries. |
| `ResourceSelectorResolutionService` | Resolves a single selector string to a `ResourceRef`. |
| `ResourceSummaryService` | Produces the dashboard summary (context info + per-type counts). |

Local-vs-remote is chosen entirely by `ResourceFacadeFactory` + the context resolver — commands
themselves are agnostic. Selector grammar is specified below, after the semantics matrix.

### CLI semantics matrix

| Aspect | `apply` | `get` | `list` | `delete` |
| --- | --- | --- | --- | --- |
| Input | manifest(s): `-f <file>`, dir + `--recursive`, or `--stdin` | selector(s), or a bare `type` | one or more `type[/name]` targets, or `%` | selector(s), or a bare `type` |
| Selector / target examples | n/a (identity from manifest) | `vs my-vars`, `vs/my-vars`, `secretset/db%`, `vs`, `vs/%`, `%`, `%/my-vars` | `kamu list vs`, `vs/my-%`, `vs/<id>`, `<id>`, `%`, `%/app-%`, `vs/a-% ss/b-%` | `vs my-vars`, `vs/my%`, `vs`, `vs/%` |
| `%` name patterns | n/a | **yes** | **yes** (`vs/my-%`); an exact name is a degenerate pattern, a `UUIDv4` is matched as an ID | **yes** |
| `%` type wildcards | n/a | **only bare `%`** (= all types, same as `%/%`); `%set`/`s%` rejected | **only bare `%`**; cannot be combined with narrower selectors | **only bare `%`** (= `%/%`); `%set`/`s%` rejected |
| May return / act on multiple | yes (per manifest) | **yes, but bounded** — selector-driven, capped by `max_results`, `--unbounded` to lift | yes (bounded by `--max-results`/`--unbounded`) | yes |
| Output modes | summary + canonical diff (dry-run *and* live apply)/warnings; verbose | `-o name` \| `-o json` \| `-o yaml`; `--spec` for apply-compatible spec | Table/CSV/JSON/Parquet (via `OutputConfig`), `-w` for wider detail | summary / dry-run preview |
| Default secret visibility | n/a | **`Encrypted`** (ciphertext); `--revealed` to decrypt | secrets not expanded in list columns | n/a |
| Relevant flags | `--dry-run`, `--recursive`, `--stdin`, `--continue-on-error` | `--ignore-not-found`, `--spec`, `--revealed`, `--max-results`/`--unbounded`, `--label`/`-l`, `--owner`, `--watch` | `--max-results`/`--unbounded`, `-w`, `-o`, `--label`/`-l`, `--owner`, `--target`, `--watch` | `--force`, `--ignore-not-found`, `--dry-run`, `--wait`, `--timeout`, `--label`/`-l` |
| Label filtering | n/a | `-l` narrows the selector expansion | `-l` narrows the listing (incl. `list %`) | `-l` narrows what `--all`/patterns resolve to |
| Filtering by owner | n/a | `--owner` narrows the selector expansion, exact names and ids included | `--owner` narrows the listing; refused for `datasets` | n/a |
| Filtering by target dataset | n/a | n/a | `--target <alias, DID or pattern>`, repeatable, filters the listing; refused for `datasets` | n/a |
| IDs of resources in other accounts | `headers.id` finds a resource only in the manifest's account | found where the type's guard allows reading; not with `--label` or `--owner`, which search | not found, as a search covers one account | as `get`; the confirmation names the account of a resource given by ID |
| Resources being deleted | a manifest taking the name of one creates a new resource and warns | shown; a name finds them only when no live resource holds it | listed | names select live resources only; an id selects a resource being deleted again |
| Deleted resources | a manifest taking the name of one creates a new resource | hidden; `--include-deleted` shows them, and a name may then match several; an id finds them; `--revealed` is refused | as `get`; `--include-deleted` lists the live ones by name, then the others newest deletion first | never selected |
| Flag semantics | default: whole batch is one transaction, a rejection/failure rolls back every manifest including earlier successes; `--continue-on-error`: apply each manifest independently so earlier successes survive a later failure; `--dry-run`: plan only, no writes | `--ignore-not-found`: skip missing selectors instead of erroring | — | `--force`: skip confirmation prompt; `--ignore-not-found`: exit OK if absent; `--dry-run`: preview resolved deletions; `--wait`: end only when the resources are deleted, or fail after `--timeout` |
| Local vs remote | identical behavior; chosen by context (`--context` to override) | identical | identical | identical |

> The `get` vs `list` boundary is *bounded selection* vs *paginated enumeration* — not the presence
> of name patterns, nor of a bare `type`, which both support. Keep `get` from growing into a second
> `list`, and keep `list` from adopting what makes `get` a selection command: the bare same-type
> form (`list vs a b` stays rejected), erroring when a selection overflows `--max-results` (`list`
> truncates), and erroring when nothing matches (`list` prints an empty table).

> **Column shape follows request arity, never results.** One named type renders that type's own
> `list_columns`; two or more (and bare `%`) fall back to generic columns plus `Type`. A two-type
> request keeps the generic shape even when only one type matches — letting the *results* decide
> would make the output schema depend on the data, so the same command could emit different columns
> on different days. A name pattern never changes the column shape.

**`list` has its own, smaller grammar**, but it shares the *lexer*. It does not invoke
`ResourceSelectionSyntaxParser` (which imposes the same-type/ref-form arg shapes); it splits each
target directly with `ResourceSelectionScanner::scan_selector_arg` in
[`list_command.rs`](/src/app/cli/src/commands/list_command.rs). Accepted: `datasets` (alone), one or
more `type[/name]` targets, bare `%` or `%/pattern`, and a bare `UUIDv4` spanning every type. The
name half is classified by the same `UUIDv4` rule the other commands use (shared as
`is_resource_id`), so an ID is matched exactly and everything else is a `%` pattern. Rejected:
mixing `datasets` with resource types, `datasets/<name>`, combining `%` with narrower selectors,
more than one `/` in a target, and the bare same-type form (`list vs a b`) that belongs to `get`.

**A bare `type` means `type/%` in every command.** `list vs`, `get vs` and `delete vs` all select
every resource of that type, and a bare `%` is likewise `%/%`. The scanner splits a `type[/name]`
argument one way for everybody — rejecting empty halves and a second `/`, and deciding where the
caret points — and a bare type simply scans with no name half; each command's *parser* then fills
in the `%`. For `get`/`delete` that happens in `ResourceSelectionSyntaxParser::parse`, and only
for a **lone** slash-free argument, so `get vs ss` stays a name lookup for `ss` rather than two
bare types.

`delete` follows the same rule rather than holding a stricter one of its own: `%` is already a
legal type token there (`delete % db-creds`, `delete %/%`), so refusing only the bare spelling
would buy no safety while making the shortest form of a common request an error. The blast radius
is bounded by the confirmation prompt and `--force` instead. The symmetry is pinned from both
sides in `test_resources_list_selectors.rs`.

**Selector grammar — accepted forms** (parsed by `ResourceSelectionSyntaxParser`,
[`resource_selection_syntax_parser.rs`](/src/app/cli/src/services/resources/impl/resource_selection_syntax_parser.rs)):
same-type list `type name1 name2 …` (no slash); slash form `type/name …` (each arg exactly one `/`);
broad forms `type %` or `type/%` (one type) and `%/%` (everything).

`%` is the **only** broad token — there is no `all` keyword. It was removed as redundant: every role
it played already had a `%` spelling, and reserving a real word at argument 0 forced a dedicated
parser variant plus an exemption to the no-mixing rule. `kamu delete --all` covers the flag form.

**The `%` wildcard is asymmetric between the two halves — this is the point.**

- **Names** may use `%` patterns freely: `vs app-%`, `vs/db-%`, `variablesets/%`.
- **Types** are matched **exactly** (case-insensitively) against a canonical selector name or alias.
  The one special token is `%` **alone**, meaning *all types*: `%/my-vars`, `%/db-%`, `%/%`.
  Any other `%`-carrying spelling in the type position (`%set`, `s%`, `%TS`) is a **usage error**, not
  a pattern.

Matching *types* by wildcard was supported once and removed: it is hard to read back (`%set` silently
covering `VariableSet` + `SecretSet` but not `Storage`) and outright dangerous on `delete`, where a
mistyped pattern widens the blast radius to types the user never named. Exact-or-everything is the
whole rule.

Parsing is purely lexical — `ResourceSelectionSyntaxParser` tokenizes `%set/foo` happily; the type
half is validated later, when `ResourceSelectionSyntaxServiceImpl::classify_type_token` resolves it.

**Intentionally rejected** (documented as a contract, not just left implicit):

- `kamu get %set foo` / `kamu get s%/db-creds` — **type wildcards** other than bare `%` are rejected
  ("Unsupported get target '…'. Supported targets: …"). Use the exact type, or `%` for all types.
  A `%`-carrying type half stays on the *resource* path in `kamu delete` even when it names no
  supported type, so the user gets this error rather than a confusing legacy-dataset one.
- `kamu get vs/foo bar` — **mixing** slash and same-type list forms in one command is rejected
  ("Cannot mix positional `type name` and slash `type/name` syntax"), with no exceptions.
- `kamu get vs/foo/extra` — the slash form must contain **exactly one** `/` (rejected: "Invalid
  resource reference").

(`kamu get %/%` — and its bare spelling `kamu get %` — *is* accepted, bounded by
`--max-results`/`--unbounded`; prefer `kamu list %` for unbounded enumeration — a guidance
boundary, not a parser rejection. `kamu delete %` is routed to the resource path rather than the
dataset one, so it means every *resource*, never a dataset glob — see
`DeleteRequestResolver::resolve`.)

**Both CLI grammars use the same scanner/parser split.** A `winnow` scanner turns the input into
`Spanned` tokens carrying byte offsets, a parser consumes those tokens, and failures render through
one shared `usage_error_at`
([`selector_error.rs`](/src/app/cli/src/services/resources/impl/selector_error.rs)) that echoes the
input and points a caret at the offending column. The offset is a byte index but the caret is padded
in *characters*, so a multi-byte prefix still lands the caret on the right column.

The two scanners differ in exactly one respect, and it is a consequence of the charset rather than a
style choice: the selector scanner has **no escape production**. Both halves of a `type/name` are
hostname-charset (`Grammar::match_resource_name`), so `/`, `,`, `=` and `\` can never occur inside a
word — there is nothing to escape, and adding an escape layer would create a code path no valid
input can reach. The label scanner needs one because label keys and values are free-form text.

**Label selector grammar (`--label`/`-l`)** — parsed by `ResourceLabelSelectorParser`
([`resource_label_selector_parser.rs`](/src/app/cli/src/services/resources/impl/resource_label_selector_parser.rs)),
with escape handling split into a companion scanner:

```ebnf
selector    = [ conjunction ] , eof ;
conjunction = predicate , { separator , predicate } ;
predicate   = word , equals , word ;
```

Flat `key=value` equality only, ANDed. Repeated flags accumulate, so `-l a=1 -l b=2` and
`-l a=1,b=2` are equivalent. `=` and `,` are reserved delimiters **everywhere, including inside
values** — a second `=` in a predicate is a syntax error, not part of the value; write `\=`,
`\,`, or `\\` for literals. An empty key is rejected; an empty value is allowed. A duplicate
authored key across all flags is an error.

Only the conjunctive fragment is expressible **on purpose**: `$not`/`$or` are representable in the
resolved tree but rejected at evaluation, and the reserved sigils are rejected by the grammar *now*
so that adding them later is a grammar extension rather than a breaking reinterpretation of input
that parses today. Likewise `!=`/`in`/`notin` produce an explicit unsupported-syntax error rather
than being silently misparsed.

`-l` applies to resources only. `list datasets -l …` and `delete datasets -l …` (including the
mixed dataset+resource form) are rejected — datasets carry no labels, and filtering only the
resource half of a mixed delete would still delete every named dataset unfiltered.

**`-l` narrows the whole invocation, which the CLI expresses per selector.** The facade has no
call-level label filter, so the CLI stamps the parsed filter onto *every* selector it builds — in
`selectors_for_query` for `list`, and via `with_labels` in the selection-resolution service for
`get`/`delete`. Because selectors are OR'd, `(A ∧ L) ∨ (B ∧ L)` is exactly `(A ∨ B) ∧ L`, so
`kamu list vs/a-% ss/b-% -l env=prod` runs the same query a call-level filter would. The CLI has
**no syntax** for per-selector labels; that capability is reachable through
GraphQL and the facade API. Adding one would be a grammar extension, not a reinterpretation of
input that parses today.

---

## 13. Data flow walkthroughs

### (a) `kamu apply -f manifest.yaml`

```mermaid
sequenceDiagram
    participant U as User / CLI
    participant D as ManifestDiscovery+Execution
    participant F as ResourceFacade (Local)
    participant R as ResourceDispatcherFactory
    participant X as Extension schema resolver
    participant UC as ApplyResourceUseCase<R>
    participant ST as Event store + repo
    participant OB as Outbox

    U->>D: apply -f manifest.yaml [--dry-run]
    D->>F: apply_manifest(ApplyManifestRequest) (or plan_apply_manifest)
    F->>F: resolve account, parse manifest ($schema, headers, spec)
    F->>R: crud_dispatcher(schema)
    R-->>F: ResourceCrudDispatcher<R>
    F->>X: canonicalize + validate labels/annotations
    X-->>F: canonical headers + warnings (or InvalidHeaders)
    F->>UC: plan(params)  %% validate + decide (create/update/untouched)
    alt dry-run
        UC-->>F: ApplyResourcePlanningDecision (Planned | Rejected)
    else live apply
        UC->>ST: append events + write snapshot (optimistic last_event_id)
        UC->>OB: produce ResourceLifecycleMessage::Applied
        UC-->>F: ApplyResourceApplicationDecision (Applied | Rejected)
    end
    F-->>U: outcome + before/after documents + warnings
```

### Canonical manifest documents

An accepted apply reports **what the resource looks like on each side** — `before` and `after`, as
canonical manifest documents — rather than a precomputed list of field-level changes.

Both are produced by `ResourceManifest::from_resource`
([`manifests/resource_manifest.rs`](/src/domain/resources/domain/src/manifests/resource_manifest.rs)),
the *same* function that backs `render_manifests`. So the diff a user sees on apply and the document
they get from `kamu get -o yaml` provably agree, and the parity is pinned by the contract test
`apply_documents_match_rendered_manifest`.

The canonical form is the authored subset — `$schema` + `headers.{account, name, labels,
annotations, ownerReferences}` + `spec` — deliberately excluding `headers.id`, `generation`, the
timestamps, and `status`. Two consequences follow directly:

- **An unchanged apply yields byte-identical documents** (`before == Some(after)`, which
  `ApplyManifestDocuments::has_changes()` reports). There are no spurious differences to normalize:
  timestamps are not in the documents, so Postgres timestamp precision cannot surface as a change.
- **`generation` never appears in a diff.** It changes on every non-`Untouched` apply, so it would
  be pure noise.

**Ordering constraint.** The documents are *computed on demand*, via `ApplyManifestPlan::documents()`,
never stored mid-construction. `headers.account` is part of the canonical manifest and the facade
finalizes it only *after* the dispatcher returns
(`plan.resource.headers.account = prepared.target_account`), so canonicalizing earlier would bake in
a stale account and surface it as a spurious difference.

The two facades reach the documents by different routes, which `ApplyManifestDocumentSource` makes
explicit rather than papering over:

- `Pair { previous }` — the **local** facade carries the raw pre-apply resource and canonicalizes on
  demand, once the account is final.
- `Canonical(documents)` — the **remote** facade receives already-canonicalized documents and has no
  resource pair to rebuild them from.

Modeling this as an enum keeps `before == None` meaning *exactly* "the resource is being created".
An earlier revision instead stored a placeholder (`before: None, after: null`) between dispatcher and
facade; that is indistinguishable from a real create, and `has_changes()` read it as "changed" even
for an untouched apply. Pinned by `apply_documents_before_is_absent_only_for_creates`.

**The `before` side costs no extra read.** It comes from `previous_state`, captured by
`ApplyResourcePlanner::plan_update_resource` from the aggregate it has already loaded, before it
mutates it. A live apply cannot simply re-read the snapshot afterwards — by then it holds the *new*
state.

**Diffing is a front-end concern.** The backend never decides granularity; the CLI does, in
[`output/resource_manifest_diff.rs`](/src/app/cli/src/output/resource_manifest_diff.rs): it walks
both documents to find the narrowest changed paths, then renders just those subtrees as colored YAML
text diffs (via `similar`). A one-label change in a large manifest therefore renders as a couple of
lines rather than two whole-object dumps — the property that motivated this design, pinned by
`one_label_change_produces_a_small_diff`.

### (b) Reconciliation

```mermaid
sequenceDiagram
    participant A as SimpleResourceController<R> (process)
    participant Ctl as SimpleResourceReconciler<R>
    participant P as LifecycleService<R>

    rect rgba(100, 150, 255, 0.15)
        A->>P: begin_reconciliation(id) → StatusUpdated if the generation is not yet reconciled and not already Reconciling (status gen. N)
    end
    rect rgba(100, 150, 255, 0.15)
        A->>Ctl: reconcile(resource)  %% e.g. SecretSet builds encrypted projection
        A->>P: complete_reconciliation(id, generation, N) → StatusUpdated (Ready)
        Note over A,Ctl: a failed reconcile rolls its transaction back
    end
    opt reconcile failed
        rect rgba(100, 150, 255, 0.15)
            A->>P: fail_reconciliation(id, generation, N, error) → StatusUpdated (Failed or Degraded)
        end
    end
    Note over A,P: deletion requested, generation or status moved: ConcurrentModification, phase 2 rolls back
```

Reconciliation is one `process` call of the type's [controller](#resource-controllers), in **two separately-committed phases**, each writing the
status at most once through the [lifecycle service](#lifecycle-service).
`SimpleResourceController::process_reconciliation` opens both transactions
([`controllers/simple_resource_controller.rs`](/src/domain/resources/services/src/controllers/simple_resource_controller.rs)):

- **Phase 1** commits the `Reconciling` status, a stable hand-off point, which brings
  `statusGeneration` to some N. A resource already `Reconciling` keeps its status, and N is its
  current `statusGeneration`.
- **Phase 2** runs the `SimpleResourceReconciler<R>` on that resource and commits `Ready` in a
  separate transaction, conditional on the generation and `statusGeneration` still being the ones
  phase 1 left.
- **A failed reconcile rolls phase 2 back**, discarding whatever the reconciler wrote, and its
  failure (`Failed` or `Degraded`, under the same conditions) is recorded in a transaction of its
  own: after a failed statement Postgres refuses every further one in the same transaction, so
  the failure could not be written there.
- **A changed generation between the phases** (any apply between them) rolls phase 2 back without
  saving or posting anything: the outcome was computed for a superseded generation, and the same
  `process` call reconciles the new one. A `StatusUpdated` recording its reconciliation would also make the
  configuration consumer drop projection entries the new generation still needs.
- **A resource whose deletion was requested before or between the phases** is not reconciled, or
  phase 2 rolls back: a resource being deleted never needs reconciliation. The same `process`
  call then completes its deletion.
- **Another status writer between the phases** rolls phase 2 back as well. These three cases and
  **any other write racing a phase's save** all surface as `ConcurrentModification`, after which
  `process` reads the resource again and does its next step ([Resource controllers](#resource-controllers)).
- **A failed reconciliation** is recorded as `Failed` or `Degraded`. A failure the reconciler's
  error marks transient (`ResourceReconcileError::is_transient`) is then returned as an error,
  which stops the controller's consumer until the next start, whose scan retries it. Any other
  failure returns `Ok`: it waits for a new spec.
- **A resource left in `Reconciling`** (phase 2 never completed, say after a crash) is still not
  reconciled, so the startup scan after a restart reconciles it.

### (c) Deletion

```mermaid
sequenceDiagram
    participant RQ as RequestResourcesDeletionUseCase<R>
    participant P as LifecycleService<R>
    participant OB as Outbox
    participant A as SimpleResourceController<R> (process)
    participant Ctl as SimpleResourceReconciler<R>

    RQ->>P: request_deletion(ids) → DeletionRequested (Deleting)
    P->>OB: produce ResourceLifecycleMessage::DeletionRequested (one per batch)
    OB-->>A: deliver DeletionRequested, process(id) for each resource it names
    rect rgba(100, 150, 255, 0.15)
        A->>Ctl: cleanup(resource)  %% e.g. VariableSet drops its projection entries
        Note over A,Ctl: a failed cleanup rolls its transaction back
    end
    rect rgba(100, 150, 255, 0.15)
        alt cleaned up
            A->>P: complete_deletion(id) → Deleted
            P->>OB: produce ResourceLifecycleMessage::Deleted
        else cleanup failed
            A->>P: record_cleanup_failure(id) → StatusUpdated (cleanup-failed)
        end
    end
```

Deletion runs in two steps, as the ODF resource framework defines them
([`use_cases/request_deletion.rs`](/src/domain/resources/services/src/use_cases/request_deletion.rs),
[`controllers/simple_resource_controller.rs`](/src/domain/resources/services/src/controllers/simple_resource_controller.rs)):

- **Requesting deletion** moves the resource to `Deleting` and frees its name
  ([§6](#6-persistence-model)). Its headers and spec can no longer change, and it is no longer
  reconciled. Requesting the deletion of a resource already being deleted, by its id, posts the
  message again.
- **Completing the deletion** is one `process` call per resource: it runs the reconciler's
  `cleanup`, then appends `Deleted` and posts a `Deleted` message of its own. A resource that no
  longer waits for cleanup is skipped, so processing it twice completes its deletion once.
- **A deleted resource is kept** until its [retention](#retention) ends, then [purged](#purge).
- **The cleanup runs in a transaction of its own**, so a failure, a database error included,
  discards whatever the reconciler wrote before failing; the outcome is recorded in the next one.
  A concurrent modification while completing the deletion makes `process` read the resource again
  and do its next step. One while recording a cleanup failure leaves the
  other writer's status, and the cleanup error is still returned.
- **A failed cleanup is retried.** The resource stays `Deleting` with a `ReconciliationError`
  condition, code `cleanup-failed`, unless another writer updated its status since the cleanup
  started; that status then stands. `process` then returns the error, which stops the
  controller's consumer until the next start; the startup scan then retries the cleanup, as does
  deleting the resource again by its id. A resource left `Deleting` by a crash is found by the same
  scan.
- **The phase a delete reports** is the one at the time of the response: `Deleting` unless the
  controller completed the deletion before it. A local workspace processes a command's messages once
  its transaction has committed, so `kamu delete` there reports afterwards, through a
  `PostCommandActions` step, which reads the phase again.
  A resource still `Deleting` there gets a hint to retry by id. The command runs in one
  transaction, so when any deletion fails the others are reported as rolled back.

### (d) Waiting and watching

The API has no push channel, so the CLI polls. `kamu delete --wait`, `kamu list --watch` and
`kamu get --watch` share one loop, `PollingWatch`
([`services/polling_watch.rs`](/src/app/cli/src/services/polling_watch.rs)). A `Watched` says what to
read, what to report of each reading and when to stop; the loop owns the rest:

- **Interval and deadline.** Readings start at least a second apart. A reading that takes more than
  30 seconds has failed.
- **Failed readings are skipped,** since a server may be back by the next one. The loop reports when
  they start and stop failing. Access refused right after another failed reading ends the watch with
  that error, such as after the token expired.
- **No open transaction.** The loop runs as a `PostCommandActions` step after the command's
  transaction, and asks for none itself (`PostCommandAction::needs_transaction`). Each reading opens
  one of its own, so a local workspace sees what other processes commit.

**`kamu delete --wait`** reports the end of the cleanup.

- A resource the server no longer finds was purged, if it is in the caller's own account. One named by
  ID may be in another account, where the caller may have lost access to it, so its deletion is not
  confirmed and the command fails.
- After `--timeout` the command fails and names those still `Deleting`; their deletion goes on.
- A local workspace has nothing to wait for, since no controller runs once the command ends, so there
  the command fails at once when a resource is still `Deleting`.

**`kamu get --watch`** reads the resources found at the start by ID, and ends once all are deleted. It
fails if one is no longer found, as `--wait` does.

**`kamu list --watch`** prints what `ResourceChanges`
([`services/resources/resource_changes.rs`](/src/app/cli/src/services/resources/resource_changes.rs))
finds, until interrupted. Deletions are shown whatever the visibility, since a finished task is
deleted at once. A streamed table keeps its header and column widths; a longer value continues on
the next lines of its cell.

How a reading stays small:

- A search returns live resources by their last update and deleted ones by their deletion, newest
  first. A reading takes the first page of both, and more only until it reaches what it has seen. It
  asks for no total count, which would read every match.
- A write is committed after the time it carries, so a reading also looks ten seconds further back
  than the newest update known before the last reading (`ResourceUpdateTimes`). The last reading's own
  newest would not do: it makes several searches, and the last one may find something newer than what
  the first one missed.
- Once ten readings found nothing newer, the next ones stop at the newest update. Otherwise a change of
  thousands of resources at once would be read again each time.

How `--target` is followed:

- Names and patterns are matched once, at the start. The watch then keeps to those datasets, also after a
  rename. A dataset that starts matching later does not join, and a target that matches nothing is an
  error.
- Each reading looks the datasets up again by ID (`ResourceTargetLookupService`), as who may read them
  may change. One the user may no longer read stops showing its tasks, and the watch goes on with the
  others. Once it can be read again its changes are shown, but not all of those made in between.
- A dataset that cannot be read may be a deleted one of the user's own, so it stays in the watch, in a
  search of its own (`SearchResourcesRequest::split_by_target_access`): a search with an unreadable
  target is allowed in the user's own account only.
- A listing without `--watch` is split into searches the same way (`ResourceListing` merges the
  results), but fails if a dataset given by name is not found.

**Limits.** A state that lasts less than the interval may be missed. A resource that stops matching,
such as by losing a label, is not reported. A resource that is `Deleting` while more than a page of
others were deleted after it shows its next change only once its deletion completes.

### Outbox connections

Producer: **`MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE`** (`dev.kamu.domain.resources.ResourceService`).
The apply use case and the lifecycle service that the other use cases call publish
`ResourceLifecycleMessage` variants:

```mermaid
flowchart LR
    APPLY["apply.rs"] -->|Applied| MSG[["ResourceLifecycleMessage"]]
    DEL["request_deletion.rs"] -->|DeletionRequested| MSG
    COMP["resource controllers"] -->|Deleted| MSG
    LCS["lifecycle service:<br/>every status write"] -->|StatusUpdated| MSG
    PURGE["ResourceRetentionJob"] -->|Purged| MSG

    MSG --> OB[("Outbox")]

    OB --> CTLS["SimpleResourceController&lt;S&gt;<br/>one consumer per type (S::NAME)"]
    OB --> CFG["configuration crate:<br/>ConfigurationResourceLifecycleMessageConsumer"]

    ACC[["AccountLifecycleMessage::Deleted"]] --> OB2[("Outbox")]
    OB2 --> ACCH["AccountLifecycleMessageConsumer<br/>(MESSAGE_CONSUMER_..._RESOURCE_ACCOUNT_LIFECYCLE_HANDLER)<br/>→ RequestAccountResourcesDeletionUseCase (cascade delete)"]

    DS[["DatasetLifecycleMessage::Deleted"]] --> OB3[("Outbox")]
    OB3 --> DSH["configuration crate:<br/>ConfigurationDatasetLifecycleMessageConsumer<br/>→ retracts legacy-config-target-dataset"]
```

- **Resource lifecycle** — `Applied` (from `use_cases/apply.rs`), `DeletionRequested`
  (`use_cases/request_deletion.rs`), `Deleted` (a controller completing a deletion), and
  `StatusUpdated` for every status write of the [lifecycle service](#lifecycle-service): a
  reconciliation started, succeeded or failed, a cleanup failed, or a condition patch, and `Purged`
  once deleted resources are [purged](#purge) (their IDs, one message per type). Consumed by
  each type's [resource controller](#resource-controllers), and by the configuration crate's
  projection-maintenance consumer. See
  [How reconciliation is scheduled](#how-reconciliation-is-scheduled) for the split of duties.
- **Account cascade** — when an account is deleted, `AccountLifecycleMessage::Deleted` is consumed by
  `AccountLifecycleMessageConsumer` (`MESSAGE_CONSUMER_KAMU_RESOURCE_ACCOUNT_LIFECYCLE_HANDLER`),
  which invokes `RequestAccountResourcesDeletionUseCase` to delete all of that account's resources.
- **Dataset cleanup** — when a dataset is deleted, `DatasetLifecycleMessage::Deleted` is consumed by
  the configuration crate's `ConfigurationDatasetLifecycleMessageConsumer`, which deletes the
  auto-managed `legacy-vars-*` / `legacy-secrets-*` sets and strips the now-dangling
  `legacy-config-target-dataset` label from everything else carrying it. Unlike the account cascade,
  the deleted entity is *not* the ownership scope — and the `dataset_entries` row is already gone —
  so the sweep is keyed on the dataset DID across all accounts. See
  [the legacy target-dataset label](#legacy-dataset-association--the-legacy-config-target-dataset-label).

### How reconciliation is scheduled

Reconciliation is **not** synchronous within `apply`: the type's
[resource controller](#resource-controllers) runs it. `apply` produces `Applied`, and the outbox
delivers it to the controller of the resource's type, which reads the resource and does its next
step. For `VariableSet`, `SecretSet` and `Storage` that controller is the type's
`SimpleResourceController<S>`, registered with the rest of the service layer by
`register_resource_service_layer::<S>`
([(b) Reconciliation](#b-reconciliation), [(c) Deletion](#c-deletion)).

The **second consumer**, `ConfigurationResourceLifecycleMessageConsumer` (configuration crate),
reacts to the `StatusUpdated` that records the reconciliation of the current generation to
**garbage-collect read-side projections** (drop superseded generations) — it does *not*
reconcile. A later status update of the reconciled resource keeps its `reconciledAt` and does not
trigger the cleanup again. The projection entries of a resource being deleted are removed by its
reconciler's `cleanup`. So the controller **reconciles**, the configuration consumer
**maintains projections**.

> Storage, not the messages, decides what is reconciled: a message only tells the controller
> where to look. A resource left `Reconciling` or `Deleting` by a crash, or one whose message the
> controller failed on, is found by the startup scan after a restart. A failing controller stops
> only its own consumer, so it holds back only its own type's resources.

### Lifecycle state machine

Below is the machine as implemented for `VariableSet`, `SecretSet` and `Storage`. No status writer
sets the phase: `ResourceStatusExt::derive_phase` in
[`state/resource_status.rs`](/src/domain/resources/domain/src/state/resource_status.rs) computes it
from the headers and the rest of the status. The projector applies it after every event, also
when old events are replayed, and `try_update_resource_status` applies it to a new status before
saving it, so a stored `StatusUpdated` carries the phase the projector would compute. The first
matching row wins:

| Headers and status | Phase |
|---|---|
| `deletedAt` set | `Deleted` |
| `deletionRequestedAt` set | `Deleting` |
| `observedGeneration` absent or lower than `generation` | `Pending` |
| `reconciledGeneration` at least `generation` | `Ready` |
| no `ReconciliationError` condition | `Reconciling` |
| no `reconciledGeneration` | `Failed` |
| otherwise | `Degraded` |

The `ResourceStatusExt` transitions change only those inputs: `mark_reconciling` sets
`observedGeneration` and removes the `ReconciliationError`, `mark_ready` sets
`reconciledGeneration` and removes it, `mark_failed_or_degraded` and `mark_cleanup_failed` set it.
A `mark_reconciling` that would move `observedGeneration` back, or a `mark_ready` for a generation
not observed or already reconciled, fails the command with an invariant violation and leaves the
status unchanged.

```mermaid
stateDiagram-v2
    [*] --> Pending: apply (Created)
    Pending --> Reconciling: reconcile starts<br/>(observedGeneration absent or < generation)
    Reconciling --> Ready: reconciliation succeeded
    Reconciling --> Failed: failed, nothing reconciled before
    Reconciling --> Degraded: failed, an earlier generation reconciled
    Reconciling --> Pending: spec/headers changed<br/>(outcome discarded)
    Ready --> Pending: spec/headers changed<br/>(generation bumps)
    Failed --> Reconciling: transient failure retried<br/>(error removed)
    Degraded --> Reconciling: transient failure retried<br/>(error removed)
    Failed --> Pending: re-apply (generation bumps)
    Degraded --> Pending: re-apply (generation bumps)
    Ready --> Deleting: delete
    Failed --> Deleting: delete
    Degraded --> Deleting: delete
    Pending --> Deleting: delete
    Reconciling --> Deleting: delete<br/>(outcome discarded)
    Deleting --> Deleting: cleanup failed<br/>(retried at the next start)
    Deleting --> Deleted: controller cleaned up
    Deleted --> [*]
```

**Notes on current behavior:**

- **A spec or header change leaves the status as it was last written.** `generation` bumps, so the
  phase shows `Pending` while the conditions of the previous reconciliation stay visible. Starting
  the next reconciliation removes the previous `ReconciliationError`, so the phase shows
  `Reconciling`; a failure writes it again.
- **A deleted resource shows no `ReconciliationError`.** Completing the deletion removes the error
  of a failed reconciliation or cleanup, which no longer applies; earlier status events keep it.
- **`Failed` and `Degraded` are the unhealthy phases**, shown while a `ReconciliationError`
  condition with the code and message is present: `Failed` when no generation was ever reconciled,
  `Degraded` when an earlier one was and is presumably still in effect.
- **Neither is terminal.** A failure the reconciler marks transient is retried at the next start
  ([Resource controllers](#resource-controllers)). Any other failure waits for the user to re-apply
  a changed manifest: the generation bumps and the controller reconciles it again.
- An unchanged re-apply (`Untouched`) does not bump `generation` and so does not re-trigger
  reconciliation.
- **Deletion phases take precedence** over every other phase, and are final: a resource being
  deleted is never reconciled again.
- **Replay ignores the phase stored in an event.** A `StatusUpdated` whose phase disagrees with
  its inputs, such as `Reconciling` with the error of the previous attempt still present, loads
  with the derived one (`Failed`) until the next reconciliation starts.

---

## 14. Concrete resource types (`kamu-configuration`)

Two types are functional today, both under the config `v1alpha1` schema namespace. (A third, `Storage`
(canonical selector `Storage`, aliases `storages`/`st`), lives under `src/domain/storage/`
and is wired through the same machinery but is **work in progress / not yet complete** — treat it as
an in-flight example, not a supported type. `Task` lives in the task system's crates and is described
in [task-resources.md](task-resources.md#2-task-resource).)

The canonical selector name is the schema's `TypeName` (its last path segment, e.g. `VariableSet`).
Matching against it is already case-insensitive, so `VariableSet`, `variableset`, and `VARIABLESET`
all resolve without a separate alias entry; the registered aliases below add the old
lowercase-plural form and the short code. (A lowercase spelling of the canonical name itself is
deliberately **not** registered as its own alias — it would collide with the canonical name under
case-insensitive matching and trip the CLI's duplicate-selector check; see
[`ResourcePresentationDefinition::new`](/src/domain/resources/domain/src/core/resource_presentation.rs).)

| Schema | Canonical selector | Aliases | Spec | Reconciliation |
| --- | --- | --- | --- | --- |
| `https://opendatafabric.org/schemas/config/v1alpha1/VariableSet` | `VariableSet` | `variablesets`, `vs` | `spec.variables` (name → `{ value }`; accepts scalar shorthand on input via ODF's `StructOrString`, but always round-trips as the structured `{ value }` form once parsed — RFC-adopted, see [`VariableSetSpec`](/src/domain/configuration/domain/src/resources/variable_set/spec.rs)) | Projects variable entries; status uses the standard ODF resource status. |
| `https://opendatafabric.org/schemas/config/v1alpha1/SecretSet` | `SecretSet` | `secretsets`, `ss` | `spec.secrets` (name → plaintext / `{ value }` / `{ value, contentEncoding: jwe }`) | Materializes an **encrypted** read-side projection (`SecretSetEntry`) for consumers (see [Secret handling](#secret-handling-invariant) for where encryption actually happens). |

### Values referenced by other resources

A resource that needs a configured value, such as the token of a sync task, names it by an ODF
`ValueRef`: a set by ID, or by type and name with an optional account, and a `path`, the key of the
entry. `ConfigValueResolver`
([`config_value_resolver_impl.rs`](/src/domain/configuration/services/src/services/config_value_resolver_impl.rs))
serves both steps for a principal:

| Method | Does |
| --- | --- |
| `resolve_value_handle` | turns the reference into a `ValueHandle`, looking a name up in the reference's account, or else in the account the caller passes; the key is not checked yet |
| `get_value` | reads the current value of a handle as a `SecretString`, decrypting a secret |

Both read the accepted **spec**, not the projection: a value can be used as soon as its set is
applied, even in the same manifest as the resource that uses it. A set being deleted, one of an
account the principal may not use (`ResourceAccountAccessPort`), and a missing key are all
`ConfigValueNotFoundError`, so the result does not reveal which sets exist.

### Legacy dataset association — the `legacy-config-target-dataset` label

> **Temporary.** This label exists only to keep pre-resources ingest flows working, and is expected
> to be removed once `Source` can reference a `VariableSet` directly. Deleting it will need no DB
> migration — that is the main reason it is a label and not a table.

In the old env-var system every value lived in the context of a dataset. Config resources are
top-level and account-scoped, so something has to carry that association until resource references
land. That something is a registered label whose value is the target dataset's DID:

```yaml
headers:
  labels:
    legacy-config-target-dataset: did:odf:fed012126262…
```

| | |
| --- | --- |
| Canonical URI | `https://kamu.dev/schemas/config/v1alpha1/labels/LegacyConfigTargetDataset` |
| Short name | `legacy-config-target-dataset` |
| Value | A full `did:odf:…` DID, validated with `odf::metadata::datasets::DatasetDid::from_did_str` |
| Scope | `ResourceExtensionScopeMeta::ResourceContext` over the ODF `config` context — `VariableSet` and `SecretSet` only |
| Registered by | **`kamu-configuration-services`**, not `kamu-resources-services` |

Three things about it are easy to get wrong:

- **It lives in the configuration domain.** Unlike `environment` and `description`, which are
  built-in and registered by `register_built_in_label_schema_dispatchers`, this label is declared in
  [`validation/schemas/labels/legacy_config_target_dataset.rs`](/src/domain/configuration/domain/src/validation/schemas/labels/legacy_config_target_dataset.rs)
  and registered by `register_configuration_label_schema_dispatchers`. A label that only means
  something to config resources has no business in the generic resources domain — and putting it
  there would have made the eventual deletion a cross-domain change.
- **It has no `maxLength`.** The `environment` label caps values at 63 characters; a `did:odf:` DID
  is **77**. Copying that cap would reject every legitimate value. Pinned by
  `test_accepts_a_dataset_did_longer_than_the_environment_label_limit`.
- **It is scoped, so it is not free-form anywhere else.** It is the only *dispatcher* using the
  `ResourceContext` scope variant — every built-in extension is `AnyResource` — so it is also the
  only exercise of that code path. Authored on a resource outside the `config` context, the short
  name stays free-form (with the usual warning) while the full URI is a hard `Inapplicable`
  rejection — the standard registered-extension asymmetry.

**Read path — two resolvers, one per audience.** The same lookup is served from two different
sources, because the two callers want different things:

| Caller | Trait / impl | Source | Why |
| --- | --- | --- | --- |
| Ingest / transform | `DatasetEnvVarResolver` → [`DatasetEnvVarResolverImpl`](/src/domain/configuration/services/src/dataset_env_var_resolver.rs) | reconciled **projection** | Wants reconciled state; is not racing its own writes. |
| UI / GraphQL | `DatasetEnvVarSpecResolver` → [`DatasetEnvVarSpecResolverImpl`](/src/domain/configuration/services/src/dataset_env_var_spec_resolver.rs) | accepted **spec** | Needs *read-your-writes* consistency. |

The split exists because reconciliation is asynchronous ([How reconciliation is
scheduled](#how-reconciliation-is-scheduled)): `apply` commits the spec and returns, but the
projection is only written after `Applied` travels the outbox and the two-phase reconcile commits.
The web UI re-reads with a no-cache refetch the moment its edit dialog closes, so a
projection-sourced read there loses the race deterministically — a new variable looks like it was
never added, and an edited value looks like it reverted. They are separate traits rather than two
bindings of one trait so the choice of source is explicit at each call site instead of depending on
registration order.

Everything else is identical between them — owner scoping, ordering, secrets-shadow-variables — and
the rest of this section applies to both. `DatasetEnvVarService` (the legacy GraphQL facade) resolves
only the spec-backed one; ingest resolves only the projection-backed one.

Both resolve a dataset's effective env vars by calling
`ResourceRepository::find_resource_ids_by_schema_and_label` once per kind, filtering on the
canonical URI and the dataset DID, **scoped to the dataset's owner**. Ownership scoping is a
security boundary: nothing validates the label value on write, so any account may stamp any dataset
DID on a resource it owns, and an unscoped lookup would let a stranger inject variables into someone
else's ingest — or shadow them with a `SecretSet`, which overrides variables regardless of age. The
query is served by the `resource_labels_projection` covering index
([label filtering](resources-label-filtering.md#resource_labels_projection-index)), so it is as cheap
as the association table it replaced.

**Ordering.** The binding table had an explicit `binding_order` column. The label has no such field,
so ties are broken by `created_at ASC, resource_id ASC` — oldest wins within each kind, and secrets
still override variables wholesale. `created_at` is deliberate: `updated_at` would let editing an
older set silently flip precedence.

**Write path.** [`DatasetEnvVarMutationAdapterImpl`](/src/domain/configuration/services/src/dataset_env_var_mutation_adapter.rs)
stamps the label on the resources it auto-manages. Note that it still *finds* those resources by
their well-known name (`legacy-vars-<did>` / `legacy-secrets-<did>`), not by the label: the legacy
read-modify-write path owns exactly one resource per dataset per kind, whereas the label may
legitimately match several user-authored sets that this path must not touch.

*It reads the stored spec, never the projection.* Upsert and delete both rebuild the whole set and
apply it back, so here a pre-reconcile read is not merely stale but **destructive**: it would
silently retract every entry added since the last reconcile — adding a second secret moments after
the first would drop the first. Secrets are recoverable from the spec (the pre-apply hook encrypts before
the first durable write), so that path decrypts via `SecretExt::decrypt_plaintext_bytes` rather than
reading the projection's raw-AES columns.

**Deletion path.** [`ConfigurationDatasetLifecycleMessageConsumer`](/src/domain/configuration/services/src/message_handlers/configuration_dataset_lifecycle_message_consumer.rs)
consumes `DatasetLifecycleMessage::Deleted` (producer `MESSAGE_PRODUCER_KAMU_DATASET_SERVICE`,
`TransactionalWrapped`) and retracts the association. The label is the only thing tying a config
resource to its dataset, so leaving it behind leaves a dead link: an orphaned
`legacy-vars-<multibase>` resource under a name that means nothing without its dataset, plus
dangling labels on user-authored sets.

*Two treatments, decided by name.* A resource named **exactly** the well-known name for *this*
dataset (`legacy-vars-<multibase>` / `legacy-secrets-<multibase>`, via the same
`DatasetEnvVarMutationAdapterImpl` helpers the write path uses) is auto-managed — the backfill
migration or the mutation adapter created it and the dataset was its entire reason to exist — so it
is deleted. Anything else carrying the label is user-authored and stays a legitimate top-level
resource, so only the dangling label is stripped. The comparison is against the full derived name,
never a `legacy-vars-` prefix: a resource named after *some other* dataset must be stripped, not
deleted.

*The sweep is account-free, and that is a requirement rather than a convenience.*
`DeleteDatasetUseCaseImpl::execute_plan` hard-deletes the `dataset_entries` row **before** posting
the message, and `DatasetLifecycleMessageDeleted` carries only `dataset_id` — so by the time any
consumer runs, the owning account is no longer resolvable from the dataset at all. Selection is
therefore done entirely by the globally-unique dataset DID, through
`ResourceRepository::find_resource_ids_by_schema_and_label_any_account`. This does **not** weaken
the read path's ownership scoping: there, `account_id` is a privilege boundary that stops a stranger
injecting variables into your ingest; here, retracting a pointer to an entity that no longer exists
grants nobody access to anything, and a dead link must not survive merely because it lives in
someone else's namespace.

*Authority.* The consumer runs below the facade, which is where authorization lives, so it resolves
dispatchers from the message-scoped catalog and checks no permissions. The outbox delivers it from
the background catalog, so it runs as `Principal::Node`
([identity](identity.md#background-work-runs-as-the-node)), but nothing in it reads the principal.
The `account_id` it passes to `ResourceCrudDispatcherDeletionRequest` is an ownership **scope**,
read back off each selected resource's own snapshot, not an actor claim: the use case looks the ids
up with `find_owned_snapshots` and rejects the whole request with an access error if any of them
belongs to another account. Nothing in `ResourceEventDeleted` or
`ResourceLifecycleMessageDeleted` records an actor, so there is no attribution to distort.

*Stripping is a full apply* — get the current definition, remove the label, apply it back, the
resource contract working as intended. Behaviourally it is a headers-only change: `try_update_spec`
short-circuits on an unchanged spec. Like any header change it bumps `generation` once, so the
resource is reconciled again. A `SecretSet` whose stored spec is still the backfill migration's
read-only `aes256gcm` form also changes its spec, as `SecretSetSpecPreApply` upgrades it to `jwe`
on the way through; that still bumps the generation only once. The `aes256gcm` form cannot reach
the auto-managed sets (those are deleted, not stripped), and a normally-authored set is always
already `jwe`.

*Projection GC is inherited, not repeated.* Deleting runs the reconciler's `cleanup`, which drops
the read-side entries ([(c) Deletion](#c-deletion)).

The bindings system had an equivalent consumer before the label replaced it, but it was strictly
worse: neither Postgres nor SQLite had an FK on `dataset_id`, so a lost lifecycle message already
orphaned binding rows.

### Secret handling invariant

> **Invariant:** plaintext secret material must never be written to resource events, snapshots, the
> read-side projection, logs, GraphQL responses, CLI output, diffs, or outbox payloads. `SecretSet`
> input is converted to an encrypted canonical representation **before the first durable write.**

Encryption happens in **two places — not (primarily) in the reconciler**, which is the easy wrong
assumption:

1. **Pre-apply hook — the pre-persistence boundary** ([`spec_pre_apply/secret_set.rs`](/src/domain/configuration/services/src/spec_pre_apply/secret_set.rs)).
   `SecretSetSpecPreApply`, the type's [`ResourceSpecPreApply`](#preparing-a-spec), runs inside
   the planner (`ApplyResourcePlanner::find_and_prepare`) of both `plan` and `apply`, right after it
   loads the stored resource and before any event/snapshot write. It encrypts each non-encrypted
   secret into a compact **JWE** token (`dir` + `A256GCM`, via `crypto_utils::SecretCryptor` /
   `crypto_utils::jwe`) and stores it as `Secret { value: <jwe>, contentEncoding: Some("jwe") }`,
   so the persisted `spec` **already holds ciphertext.**

   > This ordering is what makes the apply `before`/`after` documents safe: they are built from the
   > prepared state, carry the **stored (unrevealed)** spec, and never invoke
   > `ResourceSpecViewDispatcher::reveal_spec`. Pinned by the contract test
   > `apply_documents_never_expose_secret_plaintext`, which runs against both facades. "diffs" in
   > the invariant above means exactly these documents.

   The hook also handles three edge cases:
   - If new plaintext decrypts-equal to the stored JWE token, it reuses that token to avoid a
     spurious change.
   - If input is already tagged as `contentEncoding: "jwe"`, the hook decrypts it under the
     current key before trusting it. A wrong-key or tampered token becomes
     `ApplyResourceRejectionCategory::BusinessValidationFailed` (`ApplyResource*Decision::Rejected`),
     not a later reconciliation/reveal failure.
   - The read-only `contentEncoding: "aes256gcm"` form (`hex(nonce ‖ ciphertext)`) exists only for
     env-var backfill migrations, which cannot compute JWE in SQL. On the next apply, the hook
     re-materializes it as JWE even when the plaintext has not changed.

   `ResourceSpecPreApply::pre_apply` returns `ResourceSpecPreApplyOutcome<R>` so hooks can
   report key-dependent business rejections without adding resource-specific `LifecycleError`
   variants; technical failures still return `InternalError`.
2. **Reconciler — encrypted read-side projection** ([`reconcilers/secret_set.rs`](/src/domain/configuration/services/src/reconcilers/secret_set.rs)).
   `SecretSetReconcilerImpl` re-encrypts into a *separate* projection (`SecretSetEntry` rows in
   `SecretSetProjectionRepository`) that downstream consumers read; ciphertext-only, and it does not
   rewrite the resource `spec`.

**Reading back:** the secret-set spec-view dispatcher's `reveal_spec` decrypts each encrypted
secret (`contentEncoding` set) only under `SpecViewOpts::REVEALED`; the default
`SpecViewOpts::ENCRYPTED` returns the stored ciphertext unchanged.

Domain types live in `src/domain/configuration/domain/src/resources/<type>/`
(`resource.rs`, `spec.rs`, `state.rs`, `event.rs`, `reconciliation.rs`, …) — there is no per-kind
`status.rs`; status is the shared, non-generic `ResourceStatus` (see [Core traits](#core-traits)).
Each resource declares its identity and implements the core traits, e.g.:

```rust
// variable_set/resource.rs
#[derive(Aggregate, Debug)]
pub struct VariableSetResource(
    pub(crate) Aggregate<VariableSetState, ResourceEventStore<VariableSetState>>,
);

// The canonical selector is the schema `TypeName`; aliases cover the old lowercase-plural form and
// the short code. `ResourcePresentationDefinition::new` takes both.
const SELECTOR_ALIASES: &[ResourceSelectorName] = &[
    ResourceSelectorName::new_unchecked_static("variablesets"),
    ResourceSelectorName::new_unchecked_static("vs"),
];
// `SCHEMA_STR` is the const dill-registry key of the type's generic components (`#[meta]`
// requires a const); it and the typed `type_uri()` share one generated static, so they cannot
// drift.
impl ResourceSchemaProvider for VariableSetResource {
    const SCHEMA_STR: &'static str = odf::metadata::config::VariableSet::type_uri_str();
    fn type_uri() -> &'static TypeUri { odf::metadata::config::VariableSet::type_uri() }
}
impl DeclarativeResource for VariableSetResource { /* … */ }
impl ResourcePresentation for VariableSetResource { /* selector name/aliases + list columns */ }
```

The aggregate is saved to a `ResourceEventStore<State>`, an alias of `dyn EventStore<State>` that
`ResourceEventStoreBridge<R>` implements over the shared raw event store; a type declares no event
store trait of its own. The services crate names the type's controller with a marker type and
registers the generic components in `dependencies.rs`:

```rust
// resources/variable_set.rs
pub struct VariableSetControllerSpec;

impl SimpleResourceControllerSpec for VariableSetControllerSpec {
    type Resource = VariableSetResource;
    const NAME: &'static str = "dev.kamu.domain.configuration.VariableSetController";
    const REVISION: u32 = 1;
}

// dependencies.rs
register_resource_service_layer::<VariableSetControllerSpec>(catalog_builder);
catalog_builder.add::<VariableSetReconcilerImpl>();
```

### Recipe: how to add a new resource type

1. **Define the domain types** under `configuration/domain/src/resources/<type>/`: `spec.rs`
   (`#[serde(deny_unknown_fields)]`, with validation + lint), `state.rs`, `event.rs`,
   and `resource.rs` implementing `ResourceSchemaProvider`, `DeclarativeResource`,
   `ManagedResource`/`EventSourcedResource`, and `ResourcePresentation`
   (implement `SCHEMA_STR` and `type_uri() -> &'static TypeUri`, and pass the selectors to
   `ResourcePresentationDefinition::new`: the canonical one is the schema `TypeName`, the aliases
   the plural lowercase form and a short code; the singular already matches the canonical name). No `status.rs` is needed — status is inherited automatically
   via the shared `ResourceStatus`/`ResourceStatusExt`, written through the generic
   `StatusUpdated` event by the type's controller. Override `validate_spec_change` if not every
   [spec change](#spec-changes) is allowed, and add a [`ResourceSpecPreApply`](#preparing-a-spec) to
   the services crate if the spec has defaults or references.
2. **Implement a `SimpleResourceReconciler<R>`** in `configuration/services/src/reconcilers/`
   (no-op projection is fine if there's nothing to do; transform the spec here if needed — see
   `SecretSet`).
3. **Name the controller** with a `SimpleResourceControllerSpec` marker type: the resource type, a
   controller name (persisted, see [gotchas](#17-extension-points--gotchas)).
4. **Wire it into DI** from the crate's `dependencies.rs`: `register_resource_service_layer::<S>`
   registers the service layer (the generic components and dispatchers of
   [§9](#9-services-kamu-resources-services) and `SimpleResourceController<S>`, the type's
   [controller](#resource-controllers)); then `add` a spec-view
   dispatcher if the type has sensitive fields, and the `SimpleResourceReconciler<R>` impl.
5. **Test all three tiers** (see [§15](#15-tests)): a controller/service unit test, a facade contract
   case, and an E2E lifecycle test (apply → list → get → update → delete) plus a golden-view test.

`ResourceDispatcherFactory` then resolves your resource by schema metadata, so the generic CRUD
operations work without touching CLI or GraphQL code. **But "no changes" holds only for the generic
path** — a complete type still needs its DI registration, presentation metadata (aliases + list
columns), facade contract coverage, CLI golden-output test, `cynic`/schema updates if the remote
client depends on type-specific shapes, and any type-specific spec-view/pre-apply logic (+ tests).

### Recipe: driving a type with a resource controller

Instead of step 2's simple reconciler, and steps 3 and 4's simple controller:

1. **Implement `ResourceController`**: `process(id)` does the next step through the
   [lifecycle service](#lifecycle-service) in transactions of its own, records a problem of the
   resource in its status, and returns an error only for a failure worth stopping on.
2. **Make it a consumer and a startup job**, as `SimpleResourceController<S>` is: a
   `TransactionalSelfManaged` consumer of `ResourceLifecycleMessage` at
   `InitialConsumerBoundary::Latest` that calls `process` for `resource_ids_to_process`, telling
   its own status writes from other writers', and an `InitOnStartup` job that runs
   `UnsettledResourcesScan` ([Resource controllers](#resource-controllers)). Register the type's
   service layer with `register_resource_service_layer_without_controller::<R>`, which leaves the
   simple controller out.
3. **Test it** on a harness with a dispatching outbox (see [§15](#15-tests)): write, then `settle`,
   and run the startup job to model a restart.

---

## 15. Tests

Three tiers, all exercising the real `VariableSet` / `SecretSet` types. Writes only record desired
state, so a test that reads reconciled state or a completed deletion first lets the controllers
work: the harnesses' `settle` runs the `BackgroundWorkFinalizer`, as the CLI does after a command.

**Service-level (unit/integration)** —
[`src/domain/resources/services/tests`](/src/domain/resources/services/tests) and
[`src/domain/configuration/services/tests`](/src/domain/configuration/services/tests). Cover the
apply planner/executor, the simple controller's reconciliation, deletion and retries, CRUD
dispatch, persistence, the event-store bridge, and the message consumers. Configuration tests also
leave a real `VariableSet` `Reconciling`, as a crash would, and check that the startup scan
reconciles it, and that a failing `SecretSet` holds back no `VariableSet`. A `TestResource` mock
and `BaseResourceServiceHarness` (both in `services/src/testing/`) provide a type-agnostic harness,
and `ImmutableTestResource` has an immutable spec with a reference to resolve; the facade contract
tests serve both beside the real types where they need a feature no real type has
(`LocalFacadeHarnessOpts::test_resources`);
configuration tests cover the real reconcilers (incl. the `SecretSet` pre-apply hook, encrypted projection, and `reveal_spec`).

**Controllers** —
[`services/tests/tests/controllers`](/src/domain/resources/services/tests/tests/controllers/).
`ResourceServiceLayerTestHarness` drives the simple controller with a scripted reconciler over a
dispatching outbox: `settle` delivers the messages, and `run_startup_scan` runs the startup job, as
a restart would. `find_unsettled_resource_ids` has a storage-agnostic suite in
`kamu-resources-repo-tests`, wired to all three storages.

**Retention and purge** —
[`services/tests/tests/services/test_resource_retention.rs`](/src/domain/resources/services/tests/tests/services/test_resource_retention.rs)
checks the deadlines and runs `ResourceRetentionJob` batches on the in-memory stack: what is due
goes, what is not stays, batches are bounded, a failed batch leaves everything for the next,
concurrent batches purge each resource once, and the outbox keeps its messages. The purge queries
have shared repository tests, a Postgres race test of the claim, and the
[purge contract](#purge) tests read each migrated schema. The e2e scenario
`test_resources_purged_after_retention` checks the purge after CLI commands.

**Facade contract tests** —
[`src/domain/resources/facade-tests`](/src/domain/resources/facade-tests). The key idea: a
`contract_test!` macro runs **each** case against **both** a `LocalFacadeHarness` and a
`RemoteGraphqlFacadeHarness`, so the suite **enforces local/remote symmetry for the behavior it
covers** (it doesn't guarantee parity for untested paths). One file per area: `apply_manifest`,
`apply_manifest_batch`, `batch_ops`, `account_scoping`, `list_search`, `search_any_type`,
`supported_resource_types`, `get_handle`, `error_taxonomy`, `delete`, `render_manifest`, `summary`,
`spec_view_mode`, and `cross_impl` — the last asserting local and remote agree structurally, which
is the property the whole suite exists to protect. Every case carries an `RF-` id tracked in
`contract/COVERAGE.md`; retired ids keep a row there pointing at whatever absorbed them, so
coverage history lives in that ledger rather than in test comments.

Since the ref-keyed operations are batch-only, single-resource cases call them with a one-element
vec and unwrap via the `assert_single_batch_success` / `assert_single_batch_problem` helpers.

**E2E (CLI)** —
[`src/e2e/app/cli/repo-tests/src/commands/resources`](/src/e2e/app/cli/repo-tests/src/commands/resources/).
Drive the real CLI binary via `KamuCliPuppet`. A `ResourceCtx` abstraction
(`repo-tests/src/resources/context.rs`) runs every scenario against **both** an implicit local
context and a registered remote context. The `get_view.rs` helper parses `get -o json` into a
queryable `ResourceView` (`ident()`, `variable()`, `has_secret()`, `id()`, …) so assertions are
targeted rather than brittle; a golden-view test pins the whole-document shape once per type.

**CLI E2E tests cannot observe `Deleting`.** The e2e server delivers the outbox, which runs the
resource controllers, after every mutating request
([`e2e_middleware.rs`](/src/adapter/http/src/e2e/e2e_middleware.rs)), as the local CLI does before
it reports, so a deletion has completed by the time a command returns. The window
in between is covered by the facade contract tests, which hold messages back with
`OutboxProvider::Dispatching`. Slowing cleanup down or sleeping in an e2e scenario was rejected:
such tests depend on timing.

### Testing policy — what belongs where

Each tier has a distinct job; put a test at the lowest tier that can express it:

- **Service tests** validate internal state transitions and persistence edge cases — reconcile
  transitions, generation/observed-generation bookkeeping, optimistic-concurrency conflicts,
  deletion/uniqueness behavior, event-store projection. Fast, no transport.
- **Facade contract tests** validate **semantic API parity** between the local and remote facade:
  one `contract_test!` body runs against both, so behavior (including error taxonomy and batch
  positional results) stays identical. This is the canonical place to lock in facade behavior.
- **CLI E2E tests** validate **black-box user behavior** and local/remote **context symmetry** —
  argument parsing, selector grammar, output formatting (golden views), confirmation/flag behavior.

**Avoid redundant pure-GraphQL or pure-remote tests.** Once the facade contract suite is strong, a
separate remote-only or GraphQL-only test is justified *only* when it covers something the contract
suite structurally cannot: transport/error mapping, GraphQL **schema compatibility**, authentication/
authorization at the transport edge, or **`cynic` response-deserialization** in the remote client.
Otherwise the behavior is already guaranteed for both implementations by the contract tests.

---

## 16. File/crate reference map

| Layer | Crate | Directory | Key files |
| --- | --- | --- | --- |
| Domain model | `kamu-resources` | `src/domain/resources/domain/src` | `access/`, `core/`, `state/`, `values/`, `manifests/`, `repo/`, `retention/`, `dispatchers/`, `messages/`, `use_cases/`, `views/` |
| Domain schemas | `kamu-resources` | `src/domain/resources/schemas` | Informational JSON schemas for framework-owned resource extensions: built-in labels and annotations. ODF-defined extensions, such as the `ReconciliationError` condition, have none here. |
| Services | `kamu-resources-services` | `src/domain/resources/services/src` | `use_cases/{apply,request_deletion}.rs`, `controllers/`, `background_work_finalizer.rs`, `retention/resource_retention_job.rs`, `crud_dispatchers/resource_dispatcher_factory.rs`, `resource_extension_schemas/`, `message_handlers/`, `event_stores/`, `dependencies.rs` |
| Facade | `kamu-resources-facade` | `src/domain/resources/facade/src/facade` | `resource_facade.rs`, `local/` |
| Remote facade | `kamu-adapter-resources-facade-graphql` | `src/adapter/resources-facade-graphql/src` | `remote_graphql_resource_facade_impl.rs`, `cynic_api/`, `outcome_mapper/` |
| GraphQL | (adapter) | `src/adapter/graphql/src` | `queries/resources/`, `mutations/resources_mut/` |
| CLI commands | (app/cli) | `src/app/cli/src/commands` | `apply_command.rs`, `list_resources_command.rs`, `get_resource_command.rs`, `delete_resources_command.rs`, `context_*_command.rs` |
| CLI services | (app/cli) | `src/app/cli/src/services/resources` | `resource_facade_factory.rs`, `resource_manifest_{discovery,execution}_service.rs`, `resource_type_lookup_service.rs`, `resource_selection_*_service.rs`, `resource_summary_service.rs`, `resource_target_lookup_service.rs`, `resource_listing.rs`, `resource_changes.rs`, `deletion/`, `impl/` |
| CLI output | (app/cli) | `src/app/cli/src/output` | `resource_manifest_{diff,rendering}.rs`, `delete_resources_printer.rs`, `streaming_{table,lines}_writer.rs` |
| Concrete types | `kamu-configuration` / `-services` | `src/domain/configuration/{domain,services}/src` | `resources/{variable_set,secret_set}/`, `reconcilers/`, `resource_crud_dispatchers/`, `dependencies.rs` |
| Concrete type `Task` | `kamu-task-system` / `-services` | `src/domain/task-system/{domain,services}/src/resources/task` | See [its own map](task-resources.md#7-filecrate-reference-map) |
| Concrete type (WIP) | `kamu-storage` / `-services` | `src/domain/storage/{domain,services}/src` | `Storage` type (`st`/`storage`) — registered in the CLI catalog but incomplete; same machinery as above |
| Tests | several | see [§15](#15-tests) | `resources/services/tests`, `resources/facade-tests`, `e2e/app/cli/repo-tests/src/commands/resources` |

---

## 17. Extension points & gotchas

- **Dispatch is by schema.** A missing schema yields
  `UnsupportedResourceDescriptorError::NotFound`; two matching registrations yield an
  `InternalError`.
  Selector-based lookup (`variablesets`, `vs`, etc.) is a separate metadata path and yields
  selector-specific not-found/duplicate errors.
- **A miss reports not-found or no-match, by what was asked — not by whether a type was named.**
  An *exact* reference names one resource, so a miss is "was not found": `vs/my-vars` names the
  type, `%/my-vars` cannot (every type was searched) but is still a not-found. A *pattern* names
  no resource, so a miss is "did not match any". `%/my-vars` once reported pattern phrasing
  despite being an exact ref — three spellings of "one exact thing was missing". The two shapes
  are pinned apart by unit tests and by `test_resources_get_selectors` E2E on both backends.
  Note the canonical selector in these messages is the ODF type name (`VariableSet`); `variablesets`
  and `vs` are aliases.
- **`%/<name>` is a *search*, which is why it still works.** A `ResourceRef` by name must carry its
  type (§ 10), so it is fair to ask why `kamu get %/my-vars` does not. Because the CLI never builds
  a type-less ref for it: `process_any_type_exact_ref_item` issues a
  `ResourceSelector::any_type_name_pattern` search across types, then resolves each match to a
  concrete typed target. Selectors may span types; refs may not. A future reader tempted to
  "fix" the inconsistency should change neither — they are the two halves of the same rule.
- **Extension-schema dispatch is also by schema URI.** Built-in extension dispatchers are registered
  for `description`, `environment`, and the `ReconciliationError` and `CreationProvenance` status
  conditions. Registry construction is an explicit catalog-assembly step and fails on duplicate
  extension schema IDs, invalid `https://` metadata, or same-tier short-name conflicts. Full URI keys
  are exact and strict; short names are human-authored aliases resolved through case-insensitive
  `TypeName` precedence tiers. Unknown short names stay free-form with warnings, while unknown full
  URIs reject.
- **A controller's name is persisted.** It names the controller's outbox consumer, so renaming it
  starts a new consumer at the newest message; the startup scan still finds every unsettled
  resource ([Resource controllers](#resource-controllers)).
- **A controller must not react to its own status writes**: each one posts `StatusUpdated`, so it
  would loop on a failure it records ([Resource controllers](#resource-controllers)).
- **Manifests are strict** — `#[serde(deny_unknown_fields)]` means a manifest cannot carry
  `status`, timestamps, or `generation`. Those are server-owned
  ([§5a](#5a-resource-anatomy--input-vs-auto-generated)).
- **`spec` is stored as `serde_json::Value`** — the framework is schema-agnostic; per-type structure
  and validation live in the type's `spec.rs`. JSON is the storage and wire form only: code that
  knows the type works on `R::Spec` and typed labels, annotations and conditions.
- **Schema strings are validated, not normalized** — `ResourceSchemaId::parse` rejects malformed
  URLs, whitespace, query strings, fragments, trailing slashes, and too-few path segments, but it
  preserves the accepted string (stored as the inner `TypeUri`) and allows non-`opendatafabric.org`
  hosts for future custom schema namespaces.
- **Secrets are encrypted before the first durable write** (by the pre-apply hook, not the
  controller) and only decrypted on read with `SpecViewOpts::REVEALED` (CLI `--revealed`,
  GraphQL `revealed: true`); the default `SpecViewOpts::ENCRYPTED` returns the stored ciphertext
  envelope. See [Secret handling](#secret-handling-invariant) — never assume plaintext is safe to
  log or emit.
- **Two-phase apply** — `--dry-run` / `plan_apply_manifest` never writes; only `apply_manifest`
  persists and publishes the outbox message.
- **Local ≡ remote is a contract-test invariant for covered behavior** — the `contract_test!` suite
  enforces parity only for the cases it exercises (not untested paths); when changing facade
  behavior, extend that suite so both implementations stay in lockstep.
- **Phase-1 expansion is where label filters apply — phase-2 has no filter to misuse.** `get` and
  `delete` first expand selectors into identifiers (filtered), then act on those ids by
  `ResourceRef::ById`. The phase-2 batch calls — `get`, `delete`, `render_manifests` —
  take a bare `Vec<ResourceRef>`, which has no `label_filter` field at all, so a future caller
  cannot reach those methods with an unfiltered id set and a forgotten filter: there is nothing to
  forget. If a new batch shape ever needs filtering, filter during expansion (phase 1)
  rather than adding a filter field to the batch call.
- **The label-filter capability boundary is `flatten_conjunction`, in one place.** The resolved
  filter is a full boolean tree, but evaluation is AND-only. The **facade** routes through that one
  domain helper, which rejects `Not`/`Or`, and hands backends a flat `Vec<ResourceLabelPair>` inside
  the scope. Backends therefore never see an expression tree and cannot call the helper at all, so
  widening support means changing it, the scope's pair representation, and the backends — never a
  repository signature, and never the resolver.
