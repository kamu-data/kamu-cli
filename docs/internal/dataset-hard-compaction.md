# Dataset Hard Compaction — Architecture

> **Status:** in production for root datasets; covers `kamu system compact --hard`, the hard
> compaction flow, and the compaction planner and executor, which reset to metadata also uses.
> Behaviour that surprises newcomers is listed in [§9](#9-testing--gotchas).
> Type names and paths below are drawn from source — when they drift, treat the source as canonical
> and update this page.

---

## Agent / newcomer quick-start

**At a glance.**

- **Why.** A root dataset with many small appends has many small Parquet files, one per `AddData`
  that carries data, and queries pay for every file header.
- **What.** Hard compaction rewrites the history as if the data had arrived in a few large batches
  (the diagram in [§6](#6-execution)).
- **Plan.** The planner walks the chain from `HEAD` to the `Seed` and groups runs of consecutive
  `AddData` blocks into batches bounded by a file size and a record count; any other event ends a
  batch and is kept ([§5](#5-planning)).
- **Execute.** The executor merges each batch's files into one with embedded DataFusion, then
  rebuilds the chain on the original `Seed`: kept events are re-committed, each batch becomes one
  `AddData` over the same offset range.
- **Commit.** The caller moves `HEAD` to the new chain with a compare-and-swap
  ([dataset-operations.md](dataset-operations.md#3-committing-head)).
- **Consequences.** Every block hash after the `Seed` changes, so derivatives and remote copies
  cannot continue from the old blocks ([§8](#8-after-compaction)). Nothing is deleted.

**Where to start reading, by intent:**

| You want to… | Start at |
| --- | --- |
| Know which entry point does what, and who may call it | [§4 Entry points](#4-entry-points) |
| Understand how blocks are grouped | [§5 Planning](#5-planning) |
| Follow the merge and the new chain | [§6 Execution](#6-execution) |
| Know what happens to old files | [§7 Storage](#7-storage) |
| Know what breaks downstream | [§8 After compaction](#8-after-compaction) |
| Find the file for X | [§10 Reference map](#10-filecrate-reference-map) |

---

## 1. Purpose & scope

This page covers the compaction planner and executor, `CompactionJob`, the
`kamu system compact` command, and the dataset side of the hard compaction flow.

Out of scope, each with its own owner:

| Topic | Owner |
| --- | --- |
| Reset to metadata: the same services with `keep_metadata_only`, what it keeps and who triggers it | [dataset-reset.md](dataset-reset.md#6-reset-to-metadata) |
| What a rewritten `HEAD` does to block indexes, statistics, search and the dependency graph | [dataset-reset.md](dataset-reset.md#7-after-a-history-rewrite) |
| How the hard compaction task runs, and its outcomes | [task-resources.md](task-resources.md#compaction-and-resettometadata) for a `Task` resource, [task-system.md](task-system.md#72-hard-compaction-and-reset-to-metadata) for a legacy task |
| The compaction flow type, its configuration rule and schedules | [flow-system.md](flow-system.md#10-flow-types), [flow-system.md](flow-system.md#12-graphql-api) |
| Breaking-change propagation to downstream flows | [flow-system.md](flow-system.md#8-sensors-and-propagation) |
| How a derivative detects a compacted input and recovers | [derived-dataset-transform.md](derived-dataset-transform.md#7-diverged-inputs) |
| Pushing or pulling a dataset whose history diverged | [dataset-sync.md](dataset-sync.md#11-committing-validation-and-errors) |

---

## 2. ODF concepts

The [Open Data Fabric specification](https://github.com/open-data-fabric/open-data-fabric) defines
compaction only as a declared task with size and record limits; it says nothing about rewriting
history and treats the metadata chain as append-only. The pieces compaction works with:

| Topic | Spec / RFC |
| --- | --- |
| Data slices and the metadata chain | [Data Slice](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/glossary.md#data-slice), [Metadata Chain](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/glossary.md#metadata-chain) |
| `AddData`: offsets, checkpoint, watermark, source state | [AddData](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/reference.md#adddata), [RFC-001](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/001-record-offsets.md) |
| Why history is kept, and the sanctioned alternative to rewriting it | [Requirements](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/overview.md#requirements), [Retractions and Corrections](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/transformations/processing-model.md#retractions-and-corrections) |
| Compaction as a declared task | [TaskSpec::Compaction](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/reference.md#taskspeccompaction), [RFC-019 Task Types](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/019-iac-task-flow-system.md#task-types) |
| Linked-object summaries, which compaction adds up | [RFC-017](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/017-large-files-linking.md#impact-on-existing-functionality) |

---

## 3. Layers and crates

| Layer | Crate / path | Contents |
| --- | --- | --- |
| Domain interfaces | `kamu-core` — [`src/domain/core/src/services/compaction/`](../../src/domain/core/src/services/compaction) | `CompactionPlanner`, `CompactionExecutor`, `CompactionOptions`, `CompactionPlan`, `CompactionResult`, listeners, errors |
| Job | `kamu-core` — [`compaction_job.rs`](../../src/domain/core/src/dataset_jobs/compaction_job.rs); `kamu` — [`compaction_job_impl.rs`](../../src/infra/core/src/dataset_jobs/compaction_job_impl.rs) | `CompactionJob`, `CompactionError`: authorization and plan, execute, move `HEAD`, each step in its own transaction or none |
| Services | `kamu` — [`src/infra/core/src/services/compaction/`](../../src/infra/core/src/services/compaction) | `CompactionPlannerImpl`, `CompactionExecutorImpl` |
| DataFusion session config | `kamu` — [`engine_config_embedded.rs`](../../src/infra/core/src/engine/engine_config_embedded.rs) | `EngineConfigDatafusionEmbeddedCompaction` |
| CLI | `kamu-cli` — [`compact_command.rs`](../../src/app/cli/src/commands/compact_command.rs) | `kamu system compact` |
| Task adapter | `kamu-adapter-task-dataset` | `CompactionTaskWorker` for `Task` resources; `CompactionDatasetTaskPlanner`, `CompactionDatasetTaskRunner` for legacy tasks (both shared with reset to metadata) |
| Flow adapter | `kamu-adapter-flow-dataset` | `FlowControllerCompact`, `FlowConfigRuleCompact` |

---

## 4. Entry points

| Entry point | Path | Authorization | Moves `HEAD` |
| --- | --- | --- | --- |
| `kamu system compact --hard <pattern>…` | `CompactCommand` → `CompactionJob`, per dataset | Maintain, per dataset, in the job | the job, CAS on the planned head |
| Compaction flow, manual or scheduled | GraphQL `runs.triggerCompactionFlow` or a schedule set with `triggers.setTrigger` → `FlowControllerCompact` → hard compaction task | Maintain, checked by the GraphQL mutations ([flow-system.md](flow-system.md#12-graphql-api)); the task runs as `Principal::Node` ([identity.md](identity.md#background-work-runs-as-the-node)) | `CompactionJob`, run by the task's worker or runner, CAS on the planned head |
| `Compaction` task, applied directly | `CompactionTaskWorker` → `CompactionJob` | Maintain, [at apply](task-resources.md#2-task-resource) for the creator, and in the job for [the task's identity](task-resources.md#whom-a-task-runs-as) | the job, CAS on the planned head |
| Metadata-only, from `kamu pull` or a reset-to-metadata flow | see [dataset-reset.md](dataset-reset.md#6-reset-to-metadata) | | |

**CLI.** `kamu system compact` requires `--hard`; without it the command fails with "Soft
compactions are not yet supported". It expands local patterns, asks for confirmation, optionally
verifies every dataset first (`--verify`, stopping at the first failure), then compacts the
datasets one after another. `--max-slice-size` (bytes, default 300 MB) and `--max-slice-records`
(default 10 000) bound each merged file. `--keep-metadata-only` turns the run into a reset to
metadata. The command holds no database transaction of its own: listing the datasets and each
verification run in short transactions, and the job opens its own around each dataset's
compaction. Each dataset commits on its own and one failure does not stop the others: the command
then fails with "Failed to compact N/M dataset(s)", and the datasets reported as compacted stay
compacted. The outbox is processed afterwards, also when
the command fails, so the deferred consumers of the compacted datasets run before it exits.

**Job.** `CompactionJob::run` compacts one dataset with the shared plan, execute, commit shape
([dataset-operations.md](dataset-operations.md#2-plan-execute-commit)), so no transaction is open
during the merge. Specific to compaction:

- it authorizes `Compaction`, or `ResetToMetadata` with `keep_metadata_only`, through
  [`DatasetOperationGuard`](../../src/domain/datasets/domain/src/services/dataset_operation_guard.rs);
  both need Maintain;
- it commits only on `Success`; a `NothingToDo` result opens no second transaction;
- it calls the [hooks](dataset-operations.md#1-components) of its caller in both transactions, with a
  `CompactionPlanPayload` and the result;
- a `HEAD` moved by another writer during the merge fails the commit ([§6](#6-execution)).

**Flow.** The flow's preconditions, configuration and logical plan are owned by
[flow-system.md](flow-system.md#10-flow-types), and so is [which task system](flow-system.md#activation)
runs its task.

---

## 5. Planning

`CompactionPlannerImpl::plan_compaction` rejects a non-root dataset with `InvalidDatasetKind`
unless `keep_metadata_only` is set, fills in the default limits, and walks the whole chain from
`HEAD` to the `Seed`, newest block first. There is no stopping point: an earlier compaction's
output is just more `AddData` blocks.

| Block | Planner action |
| --- | --- |
| `AddData` with data | added to the current batch; if adding it would exceed `max_slice_size` or `max_slice_records` of a batch that already has data, the current batch is closed first and this slice starts a new one |
| `AddData` without data (watermark, source state or checkpoint only) | added to the current batch without counting towards the limits |
| `Seed` | recorded as the base of the new chain |
| Any other event (`SetDataSchema`, `SetPollingSource`, `AddPushSource`, `SetVocab`, `SetInfo`, `ExecuteTransform`, …) | closes the current batch and is kept as a `SingleBlock` |

Batches therefore never cross a schema change or any other metadata event, and each one starts
with empty size and record counts. A closed batch becomes:

- a **`CompactedBatch`** when it holds two or more slices: the slice URLs; a **lower bound** from
  the oldest block (`start_offset` from the oldest slice, `prev_offset`, `prev_checkpoint`); an
  **upper bound** with `end_offset` from the newest slice and the `new_checkpoint`,
  `new_source_state` and `new_watermark` of the newest block, whether or not that block carries
  data, and absent values included, since every `AddData` restates them; and the summed
  linked-object summaries;
- otherwise (one slice or none), a **`SingleBlock(hash)`** for each of its blocks, so the slice
  and the blocks without data around it are carried over as they are.

`CompactionPlan` holds the batches newest first, the `Seed` hash, the old head and block count, and
the offset column name from the oldest `SetVocab` in the chain (the default vocabulary if there is
none).

---

## 6. Execution

A chain before and after hard compaction with the default limits; `′` marks a block re-committed
with the same event but a new hash:

```mermaid
flowchart TB
    subgraph Before["Before"]
        direction LR
        A0[Seed] --> A1[SetPollingSource] --> A2[SetDataSchema] --> A3["AddData s1"] --> A4["AddData s2"] --> A5["AddData s3"] --> A6[SetInfo] --> A7["AddData s4<br/>HEAD"]
    end
    subgraph After["After"]
        direction LR
        B0[Seed] --> B1["SetPollingSource′"] --> B2["SetDataSchema′"] --> B3["AddData s1+s2+s3<br/>one merged file"] --> B6["SetInfo′"] --> B7["AddData s4′<br/>HEAD"]
    end
    Before ~~~ After
```

The `Seed` is the same block. `s1`–`s3` merge because no other event separates them; `s4` is alone
after `SetInfo`, so it is carried over. The old blocks and files stay in storage
([§7](#7-storage)).

`CompactionExecutorImpl::execute` returns `NothingToDo` when every old block other than the `Seed`
is its own batch, so nothing would merge or be dropped. Otherwise:

1. **Merge.** For every `CompactedBatch`, a DataFusion session built from
   `EngineConfigDatafusionEmbeddedCompaction` reads the batch's Parquet files, sorts by the offset
   column, and writes one file into `<run dir>/compaction-<random>/`. No engine container is
   involved. The session config can be overridden under `engine.datafusionEmbedded.compaction` in
   the CLI config.
2. **Rebuild the chain.** Starting from the original `Seed`, oldest batch first, each
   `SingleBlock` event is re-committed unchanged and each `CompactedBatch` becomes one
   `commit_add_data` with the bounds above: the same offset range, the newest checkpoint referenced
   by its existing hash, and the merged file, whose hashes and size are computed on commit. Every
   block gets a new `system_time` and `prev_block_hash`, so every hash after the `Seed` changes.
   Blocks are written with `update_block_ref: false`.
3. **Report.** `Success { old_head, new_head, old_num_blocks, new_num_blocks }`. The
   executor never moves `HEAD`. The run directory is removed when `execute` returns, with whatever
   a failed run left in it.

`CompactionJob` moves `HEAD` with a compare-and-swap against `old_head`. A write that moved `HEAD`
after planning (an ingest, a push, another compaction) makes the swap fail, and the new blocks and
merged files stay unreferenced. The job returns `CompactionError::RefCASFailed` with the
expected and actual heads, and the task fails recoverably: a `Task` resource with
[`HeadMoved`](task-resources.md#dataset-operations), a legacy task with
[`TaskErrorDatasetCommit::RefMoved`](task-system.md#72-hard-compaction-and-reset-to-metadata).

`CompactionListener` hears `begin`, the plan, the start and end of the `GatherChainInfo`,
`MergeDataslices` and `CommitNewBlocks` phases, and then either `success`, once the job has set
the new `HEAD`, or `error` with the `CompactionError` of any step. In the CLI,
`CompactionMultiProgress` (a `CompactionMultiListener`) hands each dataset a `CompactionProgress`
listener.

---

## 7. Storage

| Object | After compaction |
| --- | --- |
| Old blocks, data files, checkpoints | kept, and nothing deletes them. From the new `HEAD` only the `Seed`, the data files and checkpoints of blocks re-committed unchanged (`SingleBlock`), and the newest checkpoint of each merged batch stay reachable; the other old blocks and the original data files of merged batches do not |
| Merged files | moved into the dataset's data store on commit |
| `compaction-*` run directories | removed when the executor returns, after a failure too. What a killed process left goes at the next start, which clears `.kamu/run` |
| Blocks and files from an attempt that lost the `HEAD` swap | kept, unreferenced |

`kamu system gc` only purges the workspace cache; it does not collect unreferenced objects.
Because nothing is deleted, readers holding the old head keep working, and a reset can still move
`HEAD` back to a pre-compaction block ([dataset-reset.md](dataset-reset.md#5-reset-to-a-block)).

---

## 8. After compaction

Compaction changes every block hash after the `Seed`, so it is a history rewrite. What a rewrite
does to read models, derivatives, flows and remote copies is owned by
[dataset-reset.md](dataset-reset.md#7-after-a-history-rewrite). Specific to compaction: a
`NothingToDo` result moves nothing and reports no change downstream, and because the `Seed` is
unchanged, the Smart protocol accepts a forced push of the compacted chain.

---

## 9. Testing & gotchas

### Testing

| What | Where |
| --- | --- |
| Planner and executor: batching, limits, watermark-only blocks, offsets, schema changes, S3, metadata-only | [`test_compaction_services_impl.rs`](../../src/infra/core/tests/tests/test_compaction_services_impl.rs) |
| Job: authorization, a missing dataset, commit, a `HEAD` moved meanwhile, hooks | [`test_compaction_job.rs`](../../src/infra/core/tests/tests/dataset_jobs/test_compaction_job.rs) |
| Derivatives after compaction | `test_transform_services_impl.rs` (`test_transform_fails_on_diverged_input`, `test_transform_status_input_hard_compacted`), `test_pull_dataset_use_case.rs` (`test_pull_transform_diverged_input_resets_and_retransforms`) |
| Workers of `Task` resources (scripted merge): results, a crash or a lost claim during the merge, cancellation, failures | [`test_compaction_task_workers.rs`](../../src/adapter/task-dataset/tests/tests/test_compaction_task_workers.rs) |
| Flow controller and flow agent | `test_flow_controller_compact.rs`, `test_flow_agent/test_manual_triggers.rs` |
| GraphQL configs and runs | `test_gql_dataset_flow_configs.rs`, `test_gql_dataset_flow_runs.rs` |
| CLI end to end; push after compaction | `src/e2e/app/cli/repo-tests/src/commands/test_compact_command.rs`, `test_smart_transfer_protocol.rs` |

### Behaviour by design

| Behaviour | Why |
| --- | --- |
| Only root datasets can be hard-compacted | A derivative's blocks record what it consumed from each input; merging them would break verification by replay. Metadata-only compaction is allowed for any kind |
| A single-slice batch keeps its original block | Rewriting a lone file would change nothing but the hash |
| Offsets are preserved | Offset ranges stay valid for anything that reads by offset |
| Nothing is deleted | Readers of the old head keep working. No collector reclaims the space |
| "Soft" compaction appears in the help but is rejected | Only hard compaction is implemented |

---

## 10. File/crate reference map

| Concern | File |
| --- | --- |
| Options, plan, result, errors, listeners | [`src/domain/core/src/services/compaction/`](../../src/domain/core/src/services/compaction) |
| Planner | [`compaction_planner_impl.rs`](../../src/infra/core/src/services/compaction/compaction_planner_impl.rs) |
| Executor | [`compaction_executor_impl.rs`](../../src/infra/core/src/services/compaction/compaction_executor_impl.rs) |
| Job | [`compaction_job_impl.rs`](../../src/infra/core/src/dataset_jobs/compaction_job_impl.rs) |
| CLI command, arguments, progress | [`compact_command.rs`](../../src/app/cli/src/commands/compact_command.rs), `SystemCompact` in [`cli.rs`](../../src/app/cli/src/cli.rs), [`compact_progress.rs`](../../src/app/cli/src/output/compact_progress.rs) |
| Workers of `Task` resources | [`compaction_task_worker.rs`](../../src/adapter/task-dataset/src/workers/compaction_task_worker.rs), [`compaction_task_helper.rs`](../../src/adapter/task-dataset/src/workers/compaction_task_helper.rs) |
| Legacy task planner and runner | [`compaction_dataset_task_planner.rs`](../../src/adapter/task-dataset/src/planners/compaction_dataset_task_planner.rs), [`compaction_dataset_task_runner.rs`](../../src/adapter/task-dataset/src/runners/compaction_dataset_task_runner.rs) |
| Flow controller and rule | [`flow_controller_compact.rs`](../../src/adapter/flow-dataset/src/flow_controllers/flow_controller_compact.rs), [`flow_config_rule_compact.rs`](../../src/adapter/flow-dataset/src/entities/flow_config_rules/flow_config_rule_compact.rs) |
