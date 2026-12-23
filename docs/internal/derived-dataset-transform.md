# Derived Dataset Transform — Architecture

> **Status:** in production; covers transforms of derivative datasets by `kamu pull`, transform
> flows and `kamu verify`. Behaviour that surprises newcomers is listed in
> [§11](#11-testing--gotchas).
> Type names and paths below are drawn from source — when they drift, treat the source as canonical
> and update this page.

---

## Agent / newcomer quick-start

**At a glance.**

- A **derivative dataset** declares a `SetTransform`: input datasets (by ID, each with a query
  alias) and a SQL query for a named **engine**.
- Kamu never runs that SQL itself: it hands it to a versioned **engine container** (Spark, Flink,
  DataFusion, RisingWave) through the ODF engine protocol, one container per run.
- **Plan** reads the derivative's chain: the transform, its schema, and the last
  `ExecuteTransform`, which records how far each input was consumed.
- **Elaborate** turns that into a request: per input, the slices and watermarks added since the
  consumed block — or "up to date" when there are none.
- **Execute** runs the engine and appends `SetDataSchema` (first time only) and one
  `ExecuteTransform`, without moving `HEAD`; the caller commits
  ([dataset-operations.md](dataset-operations.md)).
- If an input's history is rewritten (compaction, reset), the derivative cannot continue from the
  consumed block: it must be reset to metadata and recomputed ([§7](#7-diverged-inputs)).

```mermaid
sequenceDiagram
    participant J as TransformJob
    participant P as TransformPlanner
    participant X as TransformExecutor
    participant E as Engine container
    participant C as MetadataChain

    rect rgba(100, 150, 255, 0.15)
    J->>P: elaborate at current heads
    P-->>J: request, or UpToDate
    J->>J: authorize Transform on the inputs read
    end
    J->>X: execute_transform(request)
    X->>E: provision, mount inputs, run query
    E-->>X: data file, checkpoint, offsets
    X->>X: append SetDataSchema?, ExecuteTransform
    X-->>J: Updated { old_head, new_head }
    rect rgba(100, 150, 255, 0.15)
    J->>C: CAS HEAD old_head → new_head
    end
```

**Where to start reading, by intent:**

| You want to… | Start at |
| --- | --- |
| Know the ODF concepts this builds on | [§2 ODF concepts](#2-odf-concepts) |
| Follow a transform end to end | [§4 Plan, elaborate, execute](#4-plan-elaborate-execute) |
| Understand engine containers and their I/O | [§5 Engines](#5-engines) |
| See which entry point does what | [§6 Entry points](#6-entry-points) |
| Understand rewritten inputs and resets | [§7 Diverged inputs](#7-diverged-inputs) |
| Know how failures map to task outcomes | [§9 Errors](#9-errors) |
| Find the file for X | [§12 Reference map](#12-filecrate-reference-map) |

---

## 1. Purpose & scope

This page covers the path from a `SetTransform` to a new `HEAD` of a derivative dataset: the domain
interfaces, the transform planner and executor, the engine provisioner and `ODFEngine` (the
host-side engine client), the entry points that drive them, and transform replay during
verification.

Out of scope, each with its own owner:

| Topic | Owner |
| --- | --- |
| How root datasets get data | [polling-ingest.md](polling-ingest.md), [push-ingest.md](push-ingest.md) |
| The shared commit-then-CAS pattern | [dataset-operations.md](dataset-operations.md#3-committing-head) |
| How `kamu pull` plans, orders and authorizes transform jobs among others | [dataset-pull.md](dataset-pull.md) |
| When a transform flow runs: sensors, reactive rules, batching, breaking-change cascades | [flow-system.md](flow-system.md) |
| How the update and reset-to-metadata tasks are queued, planned and run | [task-system.md](task-system.md) |
| What reset to metadata keeps, and how compaction rewrites an input's history | [dataset-reset.md](dataset-reset.md#6-reset-to-metadata), [dataset-hard-compaction.md](dataset-hard-compaction.md) |
| How `DatasetReferenceMessage` and other outbox messages are delivered | [outbox.md](outbox.md) |
| What an engine does with the request | the engine's own repository and the [ODF engine contract](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/transformations/engine-contract.md) |

---

## 2. ODF concepts

The [Open Data Fabric specification](https://github.com/open-data-fabric/open-data-fabric) owns
the metadata events, the engine protocol, and the meaning of watermarks, retractions and
verifiability. This page does not restate them; read these first:

| Topic | Spec / RFC |
| --- | --- |
| Derivative datasets and transformations | [Derivative Dataset](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/glossary.md#derivative-dataset), [Nature of Transformations](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/overview.md#nature-of-transformations), [Derivative Transformations](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/transformations/processing-model.md#derivative-transformations) |
| `SetTransform`, `TransformInput`, `Transform::Sql` | [SetTransform](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/reference.md#settransform), [TransformInput](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/reference.md#transforminput) |
| `ExecuteTransform` and its per-input block and offset intervals | [ExecuteTransform](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/reference.md#executetransform), [ExecuteTransformInput](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/reference.md#executetransforminput) |
| Engines and the engine protocol | [Engine](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/glossary.md#engine), [Engine Contract](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/transformations/engine-contract.md), [TransformRequest](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/reference.md#transformrequest), [TransformResponse](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/reference.md#transformresponse) |
| Engine versions and query evolution | [Engine Versioning](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/transformations/engine-contract.md#engine-versioning), [Query Evolution](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/transformations/processing-model.md#query-evolution) |
| Watermarks | [Watermark](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/glossary.md#watermark) |
| Retractions and corrections in derived data | [Retractions and Corrections](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/transformations/processing-model.md#retractions-and-corrections), [RFC-015](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/015-unified-changelog-stream-schema.md) |
| Verifying derived data by replay | [Verifiability](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/glossary.md#verifiability) |
| Offsets and schema in metadata | [RFC-001](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/001-record-offsets.md), [RFC-010](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/010-data-schema-in-metadata.md), [RFC-014](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/014-minimize-offset-scanning.md) |
| Checkpoints | [RFC-006](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/006-checkpoints-as-files.md) |

---

## 3. Layers and crates

| Layer | Crate / path | Contents |
| --- | --- | --- |
| Domain interfaces | `kamu-core` — [`src/domain/core/src/services/transform/`](../../src/domain/core/src/services/transform) | `TransformPlanner`, `TransformExecutor`, `TransformListener`, `TransformPlanPayload`, `TransformStatus`, error types |
| Engine interfaces | `kamu-core` — [`engine.rs`](../../src/domain/core/src/entities/engine.rs), [`engine_provisioner.rs`](../../src/domain/core/src/services/engine_provisioner.rs) | `Engine`, `TransformRequestExt`, `TransformResponseExt`, `EngineError`; `EngineProvisioner`, `EngineProvisioningError` |
| Transform services | `kamu` — [`src/infra/core/src/services/transform/`](../../src/infra/core/src/services/transform) | `TransformPlannerImpl`, `TransformExecutorImpl`, `transform_preliminary_plan`, `transform_helpers` |
| Engines | `kamu` — [`src/infra/core/src/engine/`](../../src/infra/core/src/engine) | `EngineProvisionerLocal`, `ODFEngine`, `EngineContainer`, the I/O strategies |
| Engine protocol client | `opendatafabric-metadata` — `odf::metadata::engines::EngineGrpcClient` | gRPC client for the ODF engine adapter inside the container |
| Chain validation | `opendatafabric-dataset-impl` — [`metadata_chain_validators.rs`](../../src/odf/dataset-impl/src/entities/metadata_chain_validators.rs) | `ValidateSetTransformVisitor`, `ValidateExecuteTransformVisitor` |
| Pull planning and execution | `kamu` — [`pull_request_planner/`](../../src/infra/core/src/services/pull_request_planner), [`pull_dataset_use_case_impl.rs`](../../src/infra/core/src/use_cases/pull_dataset_use_case_impl.rs) | `kamu pull` |
| Task adapter | `kamu-adapter-task-dataset` | `UpdateDatasetTaskPlanner`, `UpdateDatasetTaskRunner::run_transform_update` |
| Flow adapter | `kamu-adapter-flow-dataset` | `FlowControllerTransform`, `DerivedDatasetFlowSensor`, `TransformFlowEvaluatorImpl` |
| Verification | `kamu` — [`verification_service_impl.rs`](../../src/infra/core/src/services/verification_service_impl.rs) | replays `ExecuteTransform` blocks |

The transform services never parse or run SQL. `EngineDatafusionInproc` runs DataFusion inside the
process, but only for ingest `preprocess` steps; its `execute_transform` is
`unimplemented!`, because a derivative must be reproducible by a versioned engine.

---

## 4. Plan, elaborate, execute

Planning and elaboration are one service, `TransformPlanner`. It only reads, and it resolves
inputs through `DatasetRegistry`, so it is called in a transaction with the target resolved in
that transaction ([§4.4](#44-transactions)):

| Method | Returns | Used by |
| --- | --- | --- |
| `describe_transform(target)` | `TransformDescription`: the transform in effect and the input handles in `SetTransform` order | pull planning, to fail a broken transform early and to check `Read` on the inputs |
| `elaborate_transform(target)` | `Elaborated(TransformExecutionPlan)` (the request and the resolved inputs) or `UpToDate` with the inputs it read, at the current heads and time | `TransformJob`, for every caller ([§4.4](#44-transactions)) |
| `rebuild_transform(target, stored)` | the `TransformExecutionPlan` of a stored plan ([§4.5](#45-rebuilding-a-stored-plan)) | `TransformJob`, when its caller gives a plan an earlier attempt stored |
| `evaluate_transform_status(target)` | `TransformStatus` ([§6](#6-entry-points)) | the transform flow sensor |
| `build_transform_verification_plan(target, range)`, `get_verification_inputs(target, range)` | one replay step per `ExecuteTransform`; the inputs those steps read ([§6](#6-entry-points)) | `kamu verify` |

### 4.1 Plan

`elaborate_transform`, `rebuild_transform` and `evaluate_transform_status` start from a
preliminary request: `build_preliminary_request_ext` walks the derivative's chain once, from
`HEAD` or from a given block when rebuilding, and reads the latest `SetTransform`,
`SetDataSchema`, `SetVocab` and `ExecuteTransform`. The commit is chained onto that starting block.
Each `SetTransform` input is paired by dataset ID with its entry in the latest `ExecuteTransform`
(none before the first run). `describe_transform` reads only the `SetTransform` in effect; the
verification plan reads its own history ([§6](#6-entry-points)).

The planner also resolves every input through `DatasetRegistry` into a `ResolvedDatasetsMap`
that later phases use to read inputs. A non-derivative target, or one without `SetTransform`,
fails with `TransformNotDefinedError`. When the inputs of the latest `SetTransform` differ from
those the last `ExecuteTransform` consumed, planning fails with `TransformInputsChangedError`
([§11](#11-testing--gotchas)).

### 4.2 Elaborate

`elaborate_transform` turns each input state into a `TransformRequestInputExt`. It writes no
blocks, moves no reference and reports to no listener.

1. `get_transform_query_input` resolves the input's current `HEAD` and its last data offset. The
   consumed position is `prev_block_hash` / `prev_offset`; anything newer becomes
   `new_block_hash` / `new_offset`.
2. It reads the input's schema and vocabulary as of the newest input block the request consumes
   (`new_block_hash`, else `prev_block_hash`), not as of the input's `HEAD` at a later rebuild. An
   input with no schema there fails with `InputNotPulledError`, naming the input, before any
   interval check.
3. `collect_unprocessed_input_blocks` iterates the input chain from the new head back to (but
   excluding) the consumed block. If the consumed block is not an ancestor of the new head, it
   fails with `InvalidInputIntervalError`, naming the input ([§7](#7-diverged-inputs)).
4. From those blocks, oldest first, it collects the physical hashes of new data slices and every
   `newWatermark` as an explicit watermark.

```mermaid
flowchart TD
    IN["For each input"] --> SCH{"Schema at the newest<br/>block to consume?"}
    SCH -->|none| NP(["InputNotPulled"])
    SCH -->|yes| ANC{"Consumed block an<br/>ancestor of the input HEAD?"}
    ANC -->|no| DIV(["InvalidInputInterval:<br/>diverged input, §7"])
    ANC -->|yes| COL["Collect new slices<br/>and watermarks"]
    COL --> ANY{"Anything new, or<br/>no output schema yet?"}
    ANY -->|no| UTD(["UpToDate"])
    ANY -->|yes| REQ(["Elaborated request"])
```

The result is `UpToDate` when every input has no new slices and no new watermarks **and** the
derivative already has a schema. A derivative without a schema always runs, so that the engine can
establish the output schema even from empty inputs. `InputNotPulledError` is returned to the
caller: `kamu pull` reports it as the derivative's error, while the tasks
([task-system.md](task-system.md#71-update-dataset), [task-resources.md](task-resources.md#transform)) and the flow
sensor ([§6](#6-entry-points)) treat the derivative as up to date.

Otherwise the request gets the current time as `system_time`, which becomes the new block's system
time.

**Example.** The last `ExecuteTransform` of `report` consumed its input `orders` up to block `o2`,
offset 9. Since then `orders` gained `o3` (`AddData`, offsets 10–14) and `o4` (`AddData` with only
a new watermark). Elaboration collects the slice of `o3` and the watermark of `o4`; the request asks
the engine for input offsets 10–14, and the new `ExecuteTransform` records `o4` as consumed.

### 4.3 Execute and commit

`TransformExecutor::execute_transform(target, plan, operation_id, listener)`. `operation_id`
identifies the execution attempt ([§10](#10-local-files)):

```text
provision_engine(sql.engine)            EngineProvisionerLocal: pull image if missing,
                                        wait for a concurrency slot
engine.execute_transform(request)       ODFEngine: materialize inputs, start container,
                                        gRPC TransformRequest, fix file ownership, stop container,
                                        read the output schema from the data file
commit_execute_transform(response)
 ├─ schema known      → validate_schema_compatible(old, new)       → IncompatibleSchema
 │  schema unknown    → commit SetDataSchema(stripped of encoding) update_block_ref = false
 ├─ commit_execute_transform(ExecuteTransform, data, checkpoint)   update_block_ref = false
 │     query_inputs, prev_offset, prev_checkpoint from the request;
 │     new offsets, watermark, data, checkpoint from the engine
 └─ NoOpEvent from the chain → nothing appended
```

The result is `Updated { old_head, new_head, new_offset_interval, increment }`, or `UpToDate` when
nothing was appended. `new_offset_interval` is the records the engine produced, if any.
`increment` holds the blocks and records appended and the watermark the transform advanced to,
computed from the appended blocks with `get_increment_for_interval`, so callers need not query the
chain again. `HEAD` is moved by the caller ([§8](#8-committing-and-concurrency)).

The appended block passes `ValidateExecuteTransformVisitor`: inputs listed in `SetTransform`
order, each input's `prevBlockHash` / `prevOffset` equal to what the previous `ExecuteTransform`
consumed, and a `SetDataSchema` before the first data.

### 4.4 Transactions

All callers that commit a transform (`kamu pull`, the update task and the worker of `Transform` tasks)
run `TransformJob`, which re-resolves the target by ID in each of its transactions:

| Step | Transaction | Why |
| --- | --- | --- |
| Authorize and elaborate | one, with the target and inputs resolved through `DatasetRegistry` inside it; `Transform` is checked with the inputs the elaboration read before any result is used | the expected head and every input head come from one database snapshot, and the inputs checked are exactly those read |
| Execute | none; the target and the plan's datasets are detached first | the engine runs for minutes |
| Commit | a new one, through `MetadataChain::set_ref` with `old_head` (the request's `head`) as the expected head | the CAS fails if another writer moved `HEAD` since elaboration |

They all plan when the job runs, not when the pull or the task was planned ([§6](#6-entry-points)).

A caller may pass hooks with its attempt, as the worker does ([dataset-operations.md](dataset-operations.md#1-components)).
`on_planned` runs last in the first transaction, with the `TransformPlanPayload` of the request, unless the
transform is up to date; `on_commit` runs in the last one, before `HEAD` moves.

### 4.5 Rebuilding a stored plan

A caller that stores a plan before running the engine must be able to rebuild the same request
after a restart. `TransformPlanPayload::from_request` maps a request to that logical form: the
head, the system time, and per input the slice that `ExecuteTransform` will record. It leaves out what
the heads determine, which is derived again: the transform, whose queries may be large, and the data and
checkpoint paths. Staging paths are chosen per run.

`rebuild_transform(target, stored)` reads the target's current `HEAD` itself:

| Outcome | Meaning | The caller |
| --- | --- | --- |
| `TransformExecutionPlan` | `HEAD` is still the stored `old_block_hash`; the request is elaborated at the stored input heads and system time | runs it |
| `HeadMoved` | another writer moved `HEAD` since the plan was stored | discards the plan and elaborates again |
| `Mismatch` | the plan is for another dataset, or elaborating at the stored heads fails or yields a different request | discards the plan; this is a defect |
| `Internal` | a read failed | may retry |

Metadata at a fixed head is immutable, so the rebuilt request equals the original; the method
checks this by mapping the result back and comparing it with the stored payload.

`TransformJob` rebuilds the plan its attempt carries instead of elaborating, so a repeated attempt
processes the heads the first one planned. After `HeadMoved` or `Mismatch` it elaborates at the
current heads. Either way it checks access again.

---

## 5. Engines

### 5.1 Provisioning

`EngineProvisionerLocal` maps the transform's engine name to a configured image (`spark`, `flink`,
`datafusion`, `risingwave`; defaults in [`docker_images.rs`](../../src/infra/core/src/utils/docker_images.rs),
overridable through `EngineProvisionerLocalConfig`), ignoring case. An unknown name fails with
`UnsupportedEngineError`.

Before handing out an engine it:

- checks the image locally and pulls it once per process if missing;
- waits for a concurrency slot. In host networking mode only one engine runs at a time, and a
  configured `max_concurrency` is ignored with a warning; with a private network namespace
  `max_concurrency` applies, and when unset or `0` it is the number of CPU cores.

The returned `EngineHandle` gives the slot back when it is dropped.

### 5.2 One transform, one container

`ODFEngine::execute_transform` starts a new container for every request and stops it afterwards;
containers are not reused. Per operation it:

1. creates `RunInfoDir/transform-<operation_id>/` with `in/`, `out/` and `logs/`;
2. picks an I/O strategy from the **target's** data repo protocol:

   | Strategy | When | Inputs |
   | --- | --- | --- |
   | `EngineIoStrategyLocalVolume` | local filesystem repo | each input slice and the previous checkpoint is bind-mounted read-only from the dataset's data/checkpoint repo |
   | `EngineIoStrategyRemoteProxy` | S3, HTTP, in-memory | each object is downloaded into `in/`, then mounted read-only |

3. writes each input's schema as an empty Parquet file and mounts it next to the data;
4. sends the `TransformRequest` with `nextOffset` = `prev_offset + 1` (0 before the first output),
   each input's offset interval and explicit watermarks, and the container paths for the new data
   and checkpoint (`out/` is mounted read-write);
5. under Docker on Unix, `chown`s the outputs back to the current user, since the engine writes
   as root;
6. terminates the container and reads `out/data` and `out/checkpoint` back.

The response is checked against the contract: an offset interval without a data file, a data
file whose row count differs from the offset interval, or an output that is not a plain file, is
an `EngineError::ContractError`. A data file with no offset interval is read only for its schema
and then discarded.

Engine stdout and stderr go to `logs/`. ODF adapters log JSON lines tagged by process; when an
`EngineError` is built, the stdout log is demultiplexed into one file per process and stream
(`engine-<process>.<stream>.txt`), and the error carries the log paths so the CLI can show them.
The `ContractError`s from the checks of the engine's output files carry no log paths.
A successful run leaves nothing behind ([§10](#10-local-files)).

---

## 6. Entry points

| Entry point | Path | Authorization | Transaction scope | Moves `HEAD` |
| --- | --- | --- | --- | --- |
| `kamu pull <derivative>` | `PullCommand` → `PullDatasetUseCaseImpl` → `PullTransformJob` → `TransformJob` → planner, executor | per pull ([dataset-pull.md](dataset-pull.md#7-authorization)) | pull planning in one transaction per pull; per job, the rule of [§4.4](#44-transactions) ([dataset-pull.md](dataset-pull.md#62-per-job-runners)) | after each job |
| Transform flow, legacy task | `DerivedDatasetFlowSensor` → `FlowControllerTransform` → `LogicalPlanDatasetUpdate` → `UpdateDatasetTaskPlanner` → `UpdateDatasetTaskRunner::run_transform_update` → `TransformJob` | `Transform` in the job, which always passes for `Principal::Node`, as which the task runs; the GraphQL mutations that configure or trigger the flow check access ([flow-system.md](flow-system.md#12-graphql-api)) | the rule of [§4.4](#44-transactions), when the task runs | once |
| `Transform` task resource, applied directly or created by the transform flow in the `New` mode of [`flowSystem.taskSystem`](flow-system.md#activation) | `TransformTaskWorker` → `TransformJob` ([task-resources.md](task-resources.md#transform)) | `Transform` in the job, for [the task's identity](task-resources.md#whom-a-task-runs-as); applied directly, also Maintain [at apply](task-resources.md#2-task-resource) | the rule of [§4.4](#44-transactions), with the task's changes in the same transactions | once |
| `kamu verify <derivative>` | `VerifyCommand` → `VerifyJob` → `VerificationPlan::build` → `build_transform_verification_plan`; then `VerificationServiceImpl` → `execute_verify_transform` | Read on the target; with replay, also on its inputs (see **Verify authorization**) | the job's: authorization and the replay plan in one, the replay with none open; a replay that cannot be planned fails after the integrity checks, which explain a damaged chain better | never |
| `Verify` task resource with `replayTransform`, applied directly or created by the verify flow in the `New` mode of `flowSystem.taskSystem` | `VerifyTaskWorker` → `VerifyJob` ([task-resources.md](task-resources.md#verify)) | as `kamu verify`, for the task's identity; applied directly, also Maintain at apply | the job's, as for `kamu verify`; the task records its outcome in one of its own | never |
| Verify flow with `replayTransform`, legacy task | `FlowControllerVerify` → `VerifyDatasetTaskRunner` → `VerifyJob` ([task-system.md](task-system.md#76-verification)) | the mutation that starts the flow; the task runs as `Principal::Node` | the job's, as for `kamu verify` | never |

**`kamu pull`.** Planning, depth ordering, concurrency and authorization belong to pull
([dataset-pull.md](dataset-pull.md)). What matters for transforms: a transform at depth 1 sees
what depth 0 just committed, because elaboration re-reads input heads
([dataset-pull.md](dataset-pull.md#62-per-job-runners)).

**Transform flow.** The flow system decides when a transform runs
([flow-system.md](flow-system.md#8-sensors-and-propagation)). Transform-specific pieces that
live here:

- When the sensor is activated, `TransformFlowEvaluatorImpl` calls
  `TransformPlanner::evaluate_transform_status`. It returns `InputBreakingChange`
  ([§7](#7-diverged-inputs)), checked first; `NewInputDataAvailable` for the inputs elaboration
  would consume something from (new data or a new watermark, or any new block while the derivative
  has no schema); or `UpToDate`, also when an input was never pulled. `evaluate_transform_status`
  fails on a changed input list (`InputsChanged`); the evaluator turns that into `UpToDate` with a
  warning, so the sensor waits instead of failing.
- The update task runs the transform under the rule of [§4.4](#44-transactions) and never resets
  the derivative; how it maps a diverged or never-pulled input to its outcome is owned by
  [task-system.md](task-system.md#71-update-dataset), and for the task resource by
  [task-resources.md](task-resources.md#transform).

**Verify authorization.** `kamu verify` needs Read on the target; with replay, also Read on every
input the replay reads (`get_verification_inputs`), checked before replaying (`Verify` through
[`DatasetOperationGuard`](../../src/domain/datasets/domain/src/services/dataset_operation_guard.rs)).
A `Verify` task resource is checked the same way, for
[the task's identity](task-resources.md#whom-a-task-runs-as); one applied directly also needs
Maintain [at apply](task-resources.md#2-task-resource). A legacy verify task runs as
`Principal::Node`; the mutation that starts the flow checks Maintain on the target and Read on
the inputs that the replay reads ([flow-system.md](flow-system.md#mutations)).

**Verify.** `build_transform_verification_plan` collects the `ExecuteTransform` blocks in the
requested range and rebuilds a request for each from the block's own inputs, offsets, checkpoint
and system time, using the `SetTransform`, `SetDataSchema` and `SetVocab` in effect at that block.
`execute_verify_transform` runs each through the engine and builds the event with
`prepare_execute_transform`, without committing. It then compares the result with the recorded
event, ignoring the physical hash and size of the data slice and the whole checkpoint, which are
not reproducible. An input that does not exist fails the verification with `DatasetNotFound` before
the integrity checks, exactly as one the principal may not read, so the result does not tell which
it was.

---

## 7. Diverged inputs

When an input's history is rewritten — hard compaction, reset, a forced pull — the block the last
`ExecuteTransform` consumed is no longer an ancestor of the input's `HEAD`. Offsets cannot be
compared across the rewrite, so the derivative cannot continue.

```mermaid
flowchart LR
    S[Seed] --> O1[o1] --> O2["o2<br/>consumed by report"] --> O3[o3]
    S --> N1["compacted blocks<br/>input HEAD after compaction"]
```

Walking back from the new `HEAD` never reaches `o2`, so elaboration fails with
`InvalidInputIntervalError`.

| Path | Detection | What happens |
| --- | --- | --- |
| `kamu pull` | elaboration fails with `InvalidInputIntervalError` | an error, unless `--reset-derivatives-on-diverged-input` is set (below) |
| Transform task | elaboration fails with `InvalidInputIntervalError` | the task fails unrecoverably ([task-system.md](task-system.md#71-update-dataset)) |
| Flow sensor | `evaluate_transform_status` returns `InputBreakingChange` (checked before new data); or an upstream flow reports a `Breaking` change | with the `Recover` rule, a reset-to-metadata flow; with `NoAction`, a warning ([flow-system.md](flow-system.md#8-sensors-and-propagation)) |

With `--reset-derivatives-on-diverged-input`, `PullTransformJob` runs `CompactionJob` with
`keep_metadata_only`, which checks Maintain and commits the reset with its own CAS
([dataset-reset.md](dataset-reset.md#6-reset-to-metadata)), then runs `TransformJob` once more. The
pull reports one update, from the head before the reset to the final head.

After a reset to metadata the derivative has no `ExecuteTransform`, so the next transform consumes
every input from its first block.

---

## 8. Committing and concurrency

The executor appends `SetDataSchema` and `ExecuteTransform` without moving `HEAD`, and the caller
moves it with a CAS on the head elaboration saw ([§4.4](#44-transactions)). The shared rules are in
[dataset-operations.md](dataset-operations.md#3-committing-head). Specific to transforms:

- Another writer that moves the derivative's `HEAD` during execution (a manual `kamu pull`, a
  reset) makes the CAS fail.
- The CAS covers only the derivative. An input compacted between elaboration and execution fails
  inside the engine or at materialization.
- The schema is committed in its own block before `ExecuteTransform`; readers never see one without
  the other.

---

## 9. Errors

`TransformJob` fails with `TransformJobError`: the elaboration and execution errors
(`TransformElaborateError`, `TransformExecuteError`), or `NotFound`, `Access`, `RefCASFailed`,
`Hook` and `Internal`. `kamu pull` reports the phase errors as `TransformError`, which also wraps the
`TransformPlanError` of pull planning ([dataset-pull.md](dataset-pull.md#62-per-job-runners));
`rebuild_transform`, `evaluate_transform_status` and the verification plan have error types of
their own. Which engine errors carry log paths is in
[§5.2](#52-one-transform-one-container).

Each phase error's `is_recoverable` says whether a retry could succeed, and the engine part comes
from `EngineError::is_recoverable` and `EngineProvisioningError::is_recoverable`, which ingest
shares. An error that needs a change of metadata first is not recoverable: a missing transform, a
changed input list, a diverged input (`InvalidInputInterval`), an incompatible output schema, a
query the engine rejects (`InvalidQuery`) and an unknown engine. Everything else is recoverable,
including an input that has no data yet. The outcomes the tasks decide themselves, such as
`InputDatasetCompacted`, are in [task-system.md](task-system.md#71-update-dataset) and
[task-resources.md](task-resources.md#transform).

---

## 10. Local files

| Directory | Holds | Cleaned |
| --- | --- | --- |
| `RunInfoDir/transform-<operation_id>/in/` | input schema files; with the remote proxy, downloaded slices and checkpoint | as soon as the engine container stops, whether the run succeeded or not |
| `RunInfoDir/transform-<operation_id>/out/` | `data` and `checkpoint` written by the engine | both move into the dataset's repos on commit; a data file with no offset interval is deleted |
| `RunInfoDir/transform-<operation_id>/logs/` | engine stdout and stderr; on failure, the demultiplexed adapter logs | once the executor has appended the blocks, or when the process starts |

The executor removes the operation directory once it has appended the blocks; a failed run keeps
it, because the `EngineError` points at its log files. The executor's caller chooses
`operation_id`, one per execution attempt, so two attempts of one plan never share staged output;
it also names the engine container. The directory is created with `create_dir`, so an attempt that
reuses an ID fails instead of mixing its output with an earlier one.

---

## 11. Testing & gotchas

### Testing

- Service tests: `src/infra/core/tests/tests/test_transform_services_impl.rs`,
  `test_verification_service_impl.rs`; engine tests that run real containers:
  `src/infra/core/tests/tests/engine/` (`test_engine_transform.rs`, `test_engine_io.rs`,
  `test_engine_provisioner.rs`), and `test_engine_transform_output.rs` for the response contract
  checks, which need no container.
- Mocks in `src/domain/core/src/testing/`: `MockTransformPlanner`, `MockTransformExecutor`,
  `MockEngineProvisioner` (its engine stub can return a chosen response);
  `MockTransformFlowEvaluator` (flow-dataset `testing` feature) for sensor tests.
- CLI scenarios: `src/e2e/app/cli/repo-tests/src/commands/test_pull_command.rs`,
  `test_verify_command.rs`; those that check only CLI output are wired for SQLite only. They change
  a transform by committing a `SetTransform` through the workspace's GraphQL API.
- Server flow scenarios: `src/e2e/app/cli/repo-tests/src/test_flow.rs`, on SQLite and Postgres.
  A transform flow's failure message is generic, so they check its recoverability instead. System
  time is frozen, so a second transform flow needs the time advanced past its throttling period.
- Engine tests need Podman or Docker and pull the engine images; see
  [`DEVELOPER.md`](../../DEVELOPER.md).

### Behaviour by design

| Area | What happens | Owner |
| --- | --- | --- |
| Engines | Every transform runs out of process in a pinned engine image, one new container per run | [§3](#3-layers-and-crates), [§5.2](#52-one-transform-one-container) |
| Schema-establishing runs | A derivative without a schema runs the engine even when no input has new data | [§4.2](#42-elaborate) |
| Inputs that no longer exist | Planning fails with `InputNotFound`. For a task that is the same outcome as an input it may not read | [task-resources.md](task-resources.md#dataset-operations) |
| Inputs never ingested | `kamu pull` fails with `InputNotPulled`; the tasks and the flow sensor treat the derivative as up to date | [§4.2](#42-elaborate) |
| Diverged inputs | Never recovered by the task; recovery is the CLI flag or the flow's `Recover` rule | [§7](#7-diverged-inputs) |
| Query evolution | The query and engine of a `SetTransform` may change; its inputs may not. A changed input list fails planning with `InputsChanged`, because ODF validates `ExecuteTransform` inputs by position | here |
| Verification | Compares the replayed event with the recorded one except the data slice's physical hash and size and the checkpoint | [§6](#6-entry-points) |

---

## 12. File/crate reference map

| Concern | File |
| --- | --- |
| Planner trait, its results and status | [`transform_planner.rs`](../../src/domain/core/src/services/transform/transform_planner.rs) |
| Planner errors | [`transform_planner_errors.rs`](../../src/domain/core/src/services/transform/transform_planner_errors.rs) |
| Executor trait | [`transform_executor.rs`](../../src/domain/core/src/services/transform/transform_executor.rs) |
| Options, results, shared errors | [`transform_types.rs`](../../src/domain/core/src/services/transform/transform_types.rs) |
| Preliminary request | [`transform_preliminary_plan.rs`](../../src/infra/core/src/services/transform/transform_preliminary_plan.rs) |
| Input slicing | [`transform_helpers.rs`](../../src/infra/core/src/services/transform/transform_helpers.rs) |
| Planner: describe, elaborate, rebuild, status, verification plan | [`transform_planner_impl.rs`](../../src/infra/core/src/services/transform/transform_planner_impl.rs) |
| Stored plan | [`transform_plan_payload.rs`](../../src/domain/core/src/services/transform/transform_plan_payload.rs) |
| Reset on diverged input during `kamu pull` | [`pull_transform_job.rs`](../../src/infra/core/src/use_cases/pull_transform_job.rs) |
| Executor, commit, verification replay | [`transform_executor_impl.rs`](../../src/infra/core/src/services/transform/transform_executor_impl.rs) |
| Engine trait and request/response types | [`engine.rs`](../../src/domain/core/src/entities/engine.rs) |
| Provisioner, concurrency, images | [`engine_provisioner_local.rs`](../../src/infra/core/src/engine/engine_provisioner_local.rs) |
| `ODFEngine` (host-side engine client) | [`engine_odf.rs`](../../src/infra/core/src/engine/engine_odf.rs) |
| Engine output checked against the response | [`engine_transform_output.rs`](../../src/infra/core/src/engine/engine_transform_output.rs) |
| Container lifecycle and logs | [`engine_container.rs`](../../src/infra/core/src/engine/engine_container.rs) |
| Input materialization | [`engine_io_strategy.rs`](../../src/infra/core/src/engine/engine_io_strategy.rs) |
| Chain validators | [`metadata_chain_validators.rs`](../../src/odf/dataset-impl/src/entities/metadata_chain_validators.rs) |
| Authorization, elaboration, execution and commit of one transform | [`transform_job_impl.rs`](../../src/infra/core/src/dataset_jobs/transform_job_impl.rs) |
| Pull planning and execution | [`pull_request_planner/`](../../src/infra/core/src/services/pull_request_planner), [`pull_dataset_use_case_impl.rs`](../../src/infra/core/src/use_cases/pull_dataset_use_case_impl.rs) |
| Update task planner / runner | [`update_dataset_task_planner.rs`](../../src/adapter/task-dataset/src/planners/update_dataset_task_planner.rs), [`update_dataset_task_runner.rs`](../../src/adapter/task-dataset/src/runners/update_dataset_task_runner.rs) |
| Transform flow controller and sensor | [`flow_controller_transform.rs`](../../src/adapter/flow-dataset/src/flow_controllers/flow_controller_transform.rs), [`derived_dataset_flow_sensor.rs`](../../src/adapter/flow-dataset/src/flow_sensors/derived_dataset_flow_sensor.rs) |
| Status evaluator for flows | [`transform_flow_evaluator_impl.rs`](../../src/adapter/flow-dataset/src/services/transform_flow_evaluator_impl.rs) |
| Verification | [`verify_job_impl.rs`](../../src/infra/core/src/dataset_jobs/verify_job_impl.rs), [`verification_service_impl.rs`](../../src/infra/core/src/services/verification_service_impl.rs) |
