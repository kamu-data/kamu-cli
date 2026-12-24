# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!--
Recommendation: for ease of reading, use the following format:

## [x.y.z or Unreleased] - <date>
### Added
### Changed
### Fixed
-->
## [Unreleased] - Task IaC Stage 4
### Added
- Tasks as resources run the work of datasets: `Transform`, `PollingIngest`, `Compaction`,
  `ResetToMetadata`, `Reset`, `Verify`, `SyncFrom` and `SyncTo` tasks, and `WebhookDelivery` tasks
  of a dataset's webhook subscriptions. Whoever has `Maintain` on a dataset can apply them for it;
  a task runs with the permissions of the account that applied it
- Config: `flowSystem.taskSystem` chooses which task system runs the tasks of flows. `Legacy`, the
  default, keeps the current behaviour; `New` runs them as `Task` resources in the account of the
  dataset's owner, and their flow history shows why a task failed
- Config: `backgroundAgents.taskWorkers.executionIdentity` decides whose permissions a task of a
  flow runs with: `Enforce`, the default, those of the dataset's owner, or `LogOnly`, those of the
  node, logging each operation the owner may not do
- `SyncFrom` and `SyncTo` tasks name their remote by URL, with credentials from secret and variable
  sets (`Bearer`, AWS keys or headers). Without credentials, only tasks of administrators and the
  pulls of flows use the tokens and cloud credentials the node stores. Other tasks may sync only
  over `odf+http(s)`, `http(s)` (pull only) and `s3` URLs that lead to public addresses
- GraphQL: `triggerPushFlow` pushes a dataset to a remote one, with credentials from sets of the
  dataset's owner that the caller may use; `triggerVerifyFlow` checks the integrity of a dataset.
  Both need `Maintain`, and `DatasetFlowType` has the new values `PUSH` and `VERIFY`
- Prometheus metrics: `task_worker_denials_total` counts operations denied to a task while it
  ran, and `flow_agent_activations_total` has a new `refused` outcome for a flow whose task the
  node refused to queue
### Changed
- Breaking: GraphQL `TaskFailureReasonInputDatasetCompacted.inputDataset` returns
  `DatasetAccessResult!` instead of `Dataset!`, so that a compacted input that the caller may not
  see is not shown
- A push, a pull or a reset is refused when it activates a transform that reads a dataset the
  person may not read, and creating a dataset from a snapshot reports such an input as missing
- Flows that push a dataset or deliver a webhook are shown only to those with `Maintain` on the
  dataset, as their target URL may be private
- Listing the tasks of a dataset needs `Maintain` on it. A task is still readable by ID for those
  who may read the dataset, except `SyncFrom` and `SyncTo` tasks
- GraphQL `resumeFlow` and `resumeFlows` fail when a flow no longer meets the preconditions of
  setting its trigger, such as `Read` on every input of a transform; `resumeFlows` then resumes
  none
- A new schedule or a manual run no longer reconfigures a flow whose task is queued or running; it
  applies to the next run
- Triggering a reset flow without settings on a dataset that has no data fails with
  `FlowPreconditionsNotMet`
- `kamu verify` reports a missing data file or checkpoint, with its block, as a verification
  problem
- `kamu pull` does not reuse a savepoint of a container or EVM source made before the upgrade,
  which costs at most one more download each. The error log of a prepare command is kept in the
  directory of its ingest and removed once the ingest succeeds
- Webhooks, with `flowSystem.taskSystem: New`: `x-webhook-delivery-attempt` counts the attempts
  of a delivery, and a subscription disabled or removed before its delivery runs gets nothing sent
### Fixed
- `runningSince` of a flow process is cleared when its flow is cancelled
- A reset to the current head no longer posts a message that the dataset's reference changed

## [Unreleased] - Task IaC Stage 3
### Added
- Tasks as resources, a preview: an administrator can apply a `Task` manifest, and
  `kamu system api-server` queues and runs it. Deleting a task cancels it, and a finished task stays
  readable as a deleted resource. Only the test kind `Probe` runs so far; tasks of other kinds are
  rejected
- `kamu list tasks` shows the kind, target dataset, status and outcome of each task. `--target`
  lists the tasks of the given datasets, by ID, name or pattern, also in other accounts for anyone
  who can read the datasets. In GraphQL, `SearchResourcesInput` takes `targets`
- `kamu list --watch` and `kamu get --watch` follow resources of any type as they change. `list`
  prints one row per change until interrupted, `get` prints each changed resource again until all
  of them are deleted
- `kamu delete --wait` waits until the resources are deleted, and fails if that takes longer than
  `--timeout` (`5m` by default)
- GraphQL: `datasets.byRefPattern` returns the readable datasets that a reference or a pattern like
  `account/prefix%` matches
- Config: `backgroundAgents.taskWorkers` sets how many queued tasks of a kind run at once
  (`concurrency`, 1 by default, and `concurrencyByKind`) and how often a task that crashed is run
  again (`maxRescheduleAttempts`, 3 by default)
- Prometheus metrics of the task queue and its workers, by task kind: `task_queue_entries`,
  `task_queue_oldest_wait_seconds`, `task_worker_executions_running`, `task_worker_claims_total`,
  `task_worker_executions_ended_total` and `task_worker_loop_errors_total`
### Changed
- `kamu get` and `kamu delete` by ID also find resources of other accounts that the user may access.
  The confirmation of `kamu delete` then names the account
- GraphQL errors of operations that need a login carry the code `UNAUTHENTICATED`
- Shell completion of dataset names also accepts the account, as in `alice/my<TAB>`
### Fixed
- Tables no longer crash when they shorten a long value with non-ASCII characters
- The progress bars of `kamu push` show the direction as `local > remote`. Before, it was reversed

## [Unreleased]
### Added
- Deleted resources can be queried: `kamu list` and `kamu get` take `--include-deleted`, and
  `kamu summary` shows a `Deleted` column
- Resource manifests may carry `ownerReferences`, which `kamu get` shows in every manifest form.
  `kamu list` and `kamu get` take `--owner` to select the resources of one owner, and GraphQL
  `SearchResourcesInput` takes `owner`
- Newly created resources show a `CreationProvenance` condition in `kamu get` and GraphQL: who
  created the resource, and through which API
- Config: `resources.retention` sets how long deleted resources are kept, by `default` (7 days)
  and per type in `types.<Type>`; `backgroundAgents.housekeeping.resourceRetention` (`enabled`,
  `batchSize`, `interval`, `pauseBetweenBatches`) runs the purge
- Prometheus metrics of housekeeping: `housekeeping_items_removed_total`, `housekeeping_backlog`
  and `housekeeping_last_pass_timestamp_seconds`, by job
### Changed
- Deleted `VariableSet`, `SecretSet` and `Storage` resources are purged once their retention
  period ends (7 days by default), including those deleted before the upgrade. Before, they were
  kept forever
- A deleted resource keeps its name instead of being renamed to `deleted-<id>`, also for
  deletions completed before the upgrade
- `kamu get` by ID and `kamu list <type>/<id>` show a deleted resource, with phase `Deleted`,
  without `--include-deleted`. `Total` in `kamu summary` (GraphQL `totalCount`) includes deleted
  resources
- Breaking: `kamu list` and `kamu get` show resources whose deletion is in progress, with phase
  `Deleting`, and `--include-deleting` is removed. `kamu get` by name returns such a resource only
  when no live resource has the name
- Breaking: the GraphQL resource queries take `visibility: ResourceVisibility` instead of
  `includeDeleting`. By default (`INCLUDE_DELETING`) they return live resources and those whose
  deletion is in progress. The CLI and the server of its remote context must both be on this
  version, or both before it
- A resource manifest with an `id` and without a name updates that resource and keeps its name. A
  manifest without either is refused as `InvalidHeaders` with the code `MISSING_NAME`, instead of
  as a parse error
- Dataset names may be up to 128 characters long, like resource names. Creating a dataset with a
  longer name, or renaming one to it, is refused with an error that states the limit
- While a resource is being reconciled, its previous `ReconciliationError` is no longer shown; a
  new failure shows it again
### Fixed
- On Postgres, creating a resource whose name another apply took at the same time failed with
  "current transaction is aborted". It is now applied as an update

## [0.275.0] - 2026-12-24
### Changed
- The core now always follows the multi-tenant design: every dataset belongs to an account.
  As a result, some errors and messages that used to show only the dataset name may now show it
  as `<account_name>/<dataset_name>`, even in single-tenant workspaces
- Upgrading migrates the database in a way that cannot be undone, and older versions do not run on
  the migrated database. Back it up first if you may need to roll back
- GraphQL (breaking): `Dataset.alias` always includes the account name. In single-tenant workspaces
  it used to be only the dataset name
- GraphQL: `CreateDatasetResultNameCollision.accountName` is never null, including in single-tenant
  workspaces
- REST API: the OpenAPI schema of `GET /datasets/{id}` marks `owner` and its `accountId` as
  required. The endpoint already returned both

## [0.274.0] - 2026-12-10
### Added
- Prometheus metrics of `kamu system api-server`'s background agents: `background_agent_running`,
  `background_agent_restarts_total` by reason and `background_agent_last_failure_timestamp_seconds`
### Changed
- Resources (`VariableSet`, `SecretSet`, `Storage`) whose reconciliation or deletion is unfinished
  are processed again each time `kamu` starts:
  - a resource left `Reconciling` or `Deleting` by a crash is completed instead of staying stuck
  - a transient reconciliation failure or a failed cleanup is retried then, instead of waiting for
    the next apply or delete
- `kamu system api-server` keeps running when a background agent fails, panics or stops: the
  agent is logged and restarted after a delay that grows with each consecutive failure, while the
  API and the other agents keep working. Before, the whole server shut down. The delay is
  configured by `backgroundAgents.restartBackoff` (from 1s, doubling, up to 1m by default). A task
  that panics is marked failed and the next task runs
- `kamu system api-server` shuts down gracefully on Ctrl+C or SIGTERM: it stops accepting requests,
  and in-flight requests and background agents get `backgroundAgents.shutdownTimeout` (10s by
  default) to finish their current step before they are stopped; a second Ctrl+C or SIGTERM exits
  at once. Before, the process was killed at once
### Fixed
- On Postgres, a resource whose reconciliation fails on a database error now shows `Failed` (or
  `Degraded`) with that error in its status. Before, it stayed `Reconciling`, and the log showed
  only "current transaction is aborted" instead of the real cause

## [0.273.1] - 2026-12-07
### Changed
- Dependency updates:
  - dill 0.17 -> 0.18
### Fixed
- Flink transforms over large inputs no longer fail with "Heartbeat of TaskManager timed out" (Flink engine v0.18.3)

## [0.273.0] - 2026-11-23
### Added
- Config: `protocol.smartTransferProtocol.uploadProgressInterval` sets how often the server asks a
  pushing client for upload progress (default `10s`). Keep it below the idle timeout of load
  balancers in front of the server, or they close the connection during long uploads
- GraphQL: `setWatermark` can return `SetWatermarkCasFailed` with the expected and actual heads
  when the dataset's head moves concurrently, instead of an internal error
- Data types now support a shorthand for optionality, e.g. `Float64?`
### Changed
- Upgrading clears the history of tasks and flow runs, including pending manual runs. Flow
  configurations and triggers are kept, and enabled flows are scheduled again when the node starts
- Concurrent changes to a dataset are no longer overwritten: when its head moves while `kamu pull`,
  `kamu push`, `kamu system compact`, or an update, compaction or reset task works on it, the
  command or task fails with a head-moved conflict that names the expected and actual heads where
  they are known (`kamu pull` and `kamu push` print "Dataset head was moved concurrently"), instead
  of an internal error, an unrelated WebSocket error or a silent overwrite. This holds for forced
  pulls and pushes (`--force`) too, and for pushes over the smart protocol and to S3 and local file
  system repositories. Tasks that fail this way are retried. A server older than this release, and
  storage without conditional writes, still overwrite such a change
- `kamu system compact`, `kamu verify`, `kamu reset` and `kamu system diagnose` no longer hold a
  database transaction while they run, so a long compaction no longer blocks other writers to the
  node's database. `kamu system compact` commits each dataset as soon as it is compacted, so a
  failure in one dataset no longer undoes the compaction of the others
- Tasks no longer retry failures that a retry cannot fix:
  - update tasks pulling from a remote with diverged histories, an unknown repository, a missing
    remote dataset, a remote dataset named by ID, or metadata from the server that cannot be read
  - update and compaction tasks whose commit the account is not allowed to make
  - compaction tasks of a derived dataset, and reset tasks whose expected old head no longer
    matches
  - update, compaction and reset tasks of a dataset deleted after they were scheduled, which were
    retried or crashed
  - transforms whose output schema is incompatible with the dataset's schema, or whose engine is
    unknown
  - ingests whose data fails validation or does not parse as its column's type, preprocess
    steps that name an unsupported engine, fetch URLs that are not valid once variables are
    substituted, and event times that cannot be taken from the fetched source

  Network and other transient failures are still retried
- `kamu verify` with transform replay requires read permission on every input it replays; an
  unreadable input fails as not found before anything is replayed
- `kamu ingest` in a multi-tenant workspace requires write permission on the dataset, as ingesting
  through the API does
- Pulls, pushes, ingests, verification, compaction, reset and setting a watermark report a dataset
  the account may not read as not found, so a denial does not reveal that a private dataset
  exists. A dataset the account can read but may not change fails with the missing permission;
  `kamu pull` used to report it as not found
- `kamu pull` of a derivative fails with "Input dataset … has no data yet, pull it first" when an
  input has never received data, instead of reporting the derivative as up to date
- `kamu pull --reset-derivatives-on-diverged-input` resets a derivative only for an account that
  may maintain it, as `kamu system compact` and reset flows require; otherwise the pull fails with
  an access error and leaves the derivative as it is
- `${{ env.NAME }}` in a polling source no longer expands templates found inside a variable's
  value, so a variable that refers to itself no longer hangs the node, and substituted values are
  no longer written to the debug log
- `kamu pull --reset-derivatives-on-diverged-input` reports a reset derivative as updated, even when
  the transform that follows the reset has no new data to process
- `kamu pull` of several datasets still pulls the others when the remote of one is unknown or
  cannot be reached, and reports every dataset. Before, an unreachable remote pulled none of them
- `kamu pull` without `--recursive` no longer fails a requested derivative because one of its
  inputs, which it does not pull, has an ambiguous or missing source
- `kamu pull --recursive` skips an upstream dataset the account may not update and pulls the
  datasets that depend on it, instead of failing them all. A denied dataset named in the command
  still fails the pull
- A slow or unreachable remote repository no longer delays other writers to the node's database
  while `kamu pull` or an update task prepares to pull from it
- Engine names in a transform are case-insensitive (`Spark` works like `spark`)
- Without `engine.maxConcurrency`, at most one engine per CPU core runs at a time, instead of one
  per transform or preprocess step that is ready to run
- GraphQL (breaking): `FlowDescriptionUpdateResultUnknown` is removed from
  `FlowDescriptionUpdateResult`; a flow that updated a dataset always reports the blocks and
  records it added
- GraphQL: a transform flow that found nothing to do reports `FlowDescriptionUpdateResultUpToDate`,
  as ingest flows do, instead of no result
- An empty `KAMU_JWT_SECRET` is treated as unset, so a random secret is generated instead of
  signing tokens with an empty key
- Web UI 0.73.0 -> 0.74.1
- Dependency updates:
  - jsonwebtoken 11 -> 12
  - jsonschema 0.58 -> 0.63
  - libunftp 0.23 -> 0.25
  - ringbuf 0.5 -> 0.6
  - rstest 0.27 -> 0.29
### Fixed
- A polling source with an unsupported URL scheme (such as `s3://`) or fetch kind, an invalid
  header, an MQTT port out of range, a files glob ordered by event time or matching a file name that
  is not UTF-8, or an Ethereum source with neither a node URL nor a chain ID fails its ingest with
  an invalid fetch step error that is not retried, instead of crashing the node. An HTTP source
  whose `Last-Modified` header cannot be parsed is ingested as if the header were absent
- A smart protocol push whose metadata unpacks to more than 256 MiB, or holds more blocks than it
  declares, is rejected instead of exhausting the server's memory
- `kamu system compact` and compaction flows keep blocks that only set a watermark or source state
  when they cannot be merged, and a merged block takes the source state of the newest block it
  replaces, even when that block has none. Previously such a block could be dropped, moving the
  watermark back and making the next poll re-ingest data, and a dataset that was already compacted
  could be reported as compacted again, resetting its derivatives for nothing
- `kamu system compact` splits data into fewer merged blocks after a metadata event, which no longer
  counts the records before it towards the size limits
- `kamu system compact` shows which dataset failed instead of leaving its spinner running, and no
  longer shows a dataset as compacted before its new head is set
- Compaction removes its temporary files when it ends, instead of leaving them until the node
  restarts
- GraphQL: triggering a reset flow with an expected old head that is not the current head fails
  with `FlowPreconditionsNotMet`, and a reset task that fails because its old head no longer
  matches says so instead of a generic failure
- `kamu push` and `kamu pull` over the smart protocol report a destination that is ahead of the
  source as ahead, and diverged histories as diverged with the number of blocks on each side, as
  the other protocols do, instead of reporting any mismatch as diverged or, for a push, as an
  invalid interval
- `kamu pull` of a dataset whose pull alias names an unknown repository fails with "Repository …
  does not exist", and one whose pull alias names a remote dataset by ID fails with "Syncing remote
  dataset by ID is not yet supported: …", instead of an internal error
- `kamu pull` no longer shows an ingest or a transform as successful when its commit then fails
  because the dataset's head moved
- When `kamu pull --reset-derivatives-on-diverged-input` resets a derivative and the transform that
  follows fails, the error now says that the dataset was reset to its metadata
- A first `kamu pull` from a remote that fails, including when saving the pull alias fails, no
  longer leaves a dataset behind: the dataset appears only once the pull succeeds
- Update tasks that pull over the smart protocol retry a failed object download, such as an expired
  download link, instead of failing as a corrupted source
- A malformed reply during a smart protocol transfer fails the transfer instead of crashing the
  client or the server's connection
- `kamu push` over the smart protocol to a dataset ID that does not exist fails with "not found"
- `kamu push` of several datasets pushes the ones it can when others fail authorization or target
  resolution, reports every dataset, and stores a push alias for each one pushed
- `kamu push` with several repositories configured and no target says so ("Cannot choose between
  multiple repositories"), instead of blaming multiple push aliases
- A smart protocol push or pull no longer commits blocks whose data or checkpoint files were not
  transferred; the push or pull fails with nothing committed
- `kamu pull` over the simple protocol retried after a failure no longer downloads again the files
  it already copied, and its progress counts only the files it copies
- In a multi-tenant workspace, `kamu pull` from a remote no longer picks another account's dataset
  that has the same pull alias, which failed the pull and revealed that dataset's name
- `kamu pull` of a remote dataset by ID without a local name fails with an error asking for the
  destination instead of crashing
- `kamu pull` and `kamu push` into a dataset left without a head by an interrupted transfer fail
  when the incoming dataset is a different one, instead of writing its history
- `kamu push` over the smart protocol no longer reports success when the server's commit failed
  while it was asking for upload progress
- A dataset updated by a smart protocol push always notifies the node's flows; a failure to record
  the change now fails the push with nothing committed
- `kamu push` over the smart protocol reports a name collision for a long dataset alias, instead of
  a retried internal error
- `kamu push` from an older `kamu` to this node reports a failure, instead of success, when the node
  could not commit the push
- When a smart protocol transfer fails on the server, the error names the failed step instead of
  showing a JSON parse error
- When `kamu pull` or `kamu system compact` fails for some datasets, the follow-up updates of the
  datasets that did change, such as the dependency graph, complete before the command exits instead
  of on the next command
- Transform flows now run for a derivative whose input has a single record, or whose input only
  advanced its watermark; before, the flow treated them as up to date
- `kamu pull` of a derivative that defines no transform, together with other datasets or with
  `--recursive` or `--all`, fails with "Dataset does not define a transform" instead of crashing
- Changing the inputs of a derivative's transform makes its pulls, flows and verification fail with
  an error that names the dataset, instead of crashing the process
- `kamu verify` of a derivative whose query was changed no longer reports the blocks produced by
  the earlier query as not reproducible
- `kamu verify` of a derivative that ran its transform more than once no longer fails with an
  internal engine error: the input data of later transforms was skipped when they were replayed
- A transform whose engine output adds nothing no longer crashes the process; it is reported as up
  to date
- Transform, polling ingest and push ingest runs no longer leave their working files behind after
  success, and a failed fetch no longer leaves its partial download in the cache. A failed
  transform keeps only its logs and output, not its copies of the input data
- `kamu verify` checks the checkpoint of a block that adds no data, which it skipped before
- An ingest flow of a root dataset without a polling source fails instead of reporting success on
  every run
- `kamu pull` and `kamu ingest` report a CSV or JSON value that does not parse with its own message
  instead of an internal error
- When `kamu pull` fails part-way through a source that yields several batches, it reports how many
  blocks and records it ingested before the failure, along with the actual error
- Ingest flows no longer fail after their data was committed, which left downstream flows
  untriggered
- Failures to read a dataset environment variable used in a fetch step, such as a secret that
  cannot be decrypted, are reported instead of being treated as a missing value
- Re-running an ingest after its downloaded data was deleted from the cache downloads it again
  instead of recording the source as ingested without its data
- A local source file (`file://` or `FilesGlob`) that failed to ingest and was then fixed is no
  longer ingested a second time on the next poll
- A fetch savepoint left truncated by a crash or a full disk is fetched again instead of failing
  every later run until the cache is cleared
- Two datasets with the same fetch step no longer share fetched data: on a node where tenants'
  datasets polled the same URL, one dataset's first ingest could commit the data another had
  fetched with its own secrets instead of fetching
- Setting a watermark (`kamu pull --set-watermark`, GraphQL `setWatermark`) keeps the polling
  source's progress: the next poll no longer skips the source as uncacheable, or ingests again the
  files a `FilesGlob` source had already read
- Pushing data over HTTP (`POST /ingest`) returns 400 for a derived dataset, for data that does not
  match the dataset's schema or does not parse, and for a `Content-Type` header that is not valid
  text, and 409 when the dataset's head moved concurrently, instead of a server error or a crash
- The first upload into a dataset without a source no longer fails when its `odf-event-time` is
  earlier than the dataset's last change

## [0.272.1] - 2026-11-05
### Added
- Versioned files can be viewed and downloaded on nodes with local storage, including every
  kamu-cli workspace: `VersionedFileEntry.contentUrl` returns a short-lived URL served by the node
  itself, which works without request headers
- `versionedFiles.maxInBandContentSizeInBytes` config (default 10 MiB) limits the size of files
  returned in-band by `VersionedFileEntry.content`. `/ui-config` returns it as
  `versionedFiles.maxInBandContentSizeInBytes`
### Changed
- GraphQL (breaking): `VersionedFileEntry.content` fails with an error coded `CONTENT_TOO_LARGE` for
  files over the in-band limit. Use `contentUrl` for those
### Fixed
- `/query` (breaking): commitment hashes and signatures are computed over RFC 8785 (JCS) canonical
  JSON, as the ODF spec requires, so standard JCS clients can reproduce them. Commitments signed by
  earlier versions fail `/verify`
- GraphQL: `TransformInput.alias` returns the query alias the input has in `SetTransform`, not the
  input dataset's alias, and inputs keep their order. Read the dataset alias from
  `TransformInput.inputDataset`. Encoded metadata blocks (`encoded`, `blockByHashEncoded`) now match
  the stored block

## [0.272.0] - 2026-11-02
### Added
- `/ui-config` returns `webhooks.loopbackTargetsOnly`, so the Web UI validates webhook target URLs by
  the same rule as the node
- GraphQL: `MetadataChain.blocks` takes an optional `filter` that selects blocks by event type and by
  block hash prefix. `totalCount` and `pageInfo` count only the matching blocks, so clients can page
  through filtered results
- GraphQL: `DatasetMetadata.currentWatermark` accepts an optional `head` and returns the watermark as
  of that block, so a dataset's metadata can be viewed as of an earlier commit
- GraphQL: `DatasetEnvVarsMut.createEnvVariable` adds a dataset environment variable or secret, and
  returns `CreateDatasetEnvVarResultAlreadyExists` instead of overwriting a key that is already taken
### Changed
- GraphQL (breaking): the enum taken by `DatasetMetadata.metadataProjection` is renamed from
  `MetadataEventType` to `MetadataProjectionEventType`. `MetadataEventType` now lists every metadata
  event type and is used by the `MetadataChain.blocks` filter. Queries that declare
  `[MetadataEventType!]` variables for `metadataProjection` need the new type name
### Fixed
- `/query` and `/verify` no longer fail with "Response signing is not enabled" on nodes without a
  signing key. Only queries that request a `Proof` need the key
- GraphQL: `AccountFlowRuns.listDatasetsWithFlow` now includes datasets whose only flows are webhook
  deliveries, so it covers every dataset that `listFlows` returns flows for
- GraphQL: `AccountFlowRuns.listFlows` returns no flows for an account without datasets, instead of the
  flows of all accounts
- Dataset environment variables: an invalid key, an empty value, a value over 16 KiB, or more than 256
  entries is now reported as a typed result (`DatasetEnvVarInvalidKey`, `DatasetEnvVarEmptyValue`,
  `DatasetEnvVarValueTooLong`, `DatasetEnvVarTooManyEntries`) instead of "Internal error"
- Dataset environment variables with keys the current naming rules reject, such as `key-1`, no longer
  block adding, editing or deleting the dataset's other variables, and can themselves still be edited
- Dataset environment variables: two concurrent additions or edits of a dataset's variables, or of its
  secrets, no longer silently overwrite each other; the later one fails and can be retried

## [0.271.0] - 2026-10-21
### Added
- `kamu log` supports `--output-format json` and `ndjson`: each block is its YAML manifest as JSON, plus
  a `blockHash` field
- GraphQL: `DatasetMetadata.currentDownstreamDependenciesCount` returns the number of direct downstream
  datasets. Accounts that can maintain the dataset also get the private ones they cannot read
### Changed
- Updated to ODF spec v0.42.1
- GraphQL (breaking): `AccountHandle` is renamed to `ResourceOwnerHandle` and `AccountRefInput` to
  `ResourceOwnerRefInput`, following ODF. Remote resource commands need both the `kamu` CLI and the node on
  this version or later
- GraphQL (breaking): removed account-wide flow pausing: the `Account.flows.triggers.allPaused` query and
  the `pauseAccountDatasetFlows` and `resumeAccountDatasetFlows` mutations, with the now-empty
  `AccountMut.flows`. Pause and resume flows per dataset instead
- GraphQL: `ResourceHeaders` has `statusGeneration`, counting status updates, and `deletionRequestedAt`,
  and `ResourcePhase` has `DELETING` and `DELETED`, following ODF
- Resources: deleting a resource takes two steps. It shows `Deleting` until its controller has cleaned up,
  then `Deleted`; a failed cleanup keeps it `Deleting`, and deleting it again by id retries. Its name is
  free at once: applying a manifest with that name creates a new resource and warns about the one being
  deleted. `kamu delete` prints `Deleting` or `Deleted`, and GraphQL `ResourceDeleteSuccess.phase`
  reports it. Resources being deleted are hidden unless asked for with `--include-deleting` on
  `kamu list` and `kamu get`, or `includeDeleting` in the GraphQL resource queries. The summary counts
  them as `deleting` (`kamu summary`, GraphQL `ResourcePhaseCounts.deleting`)
- Resources (breaking): status conditions follow ODF. The Kamu `Ready` and `Reconciling` conditions are
  gone, since the phase tells the same. A failed reconciliation or cleanup is reported by the ODF
  `ReconciliationError` condition with a kebab-case `code` (e.g. `missing-secret-ref`, `cleanup-failed`)
  and a `message`, until the next successful reconciliation. Stored statuses are migrated
- Resources: `updatedAt` also moves when the status changes
- Resources: changing only the labels or annotations of a resource bumps its `generation` and reconciles
  it again
- Resources: after an update, the conditions of the previous reconciliation stay visible until the
  resource is reconciled again; the phase shows `Pending` meanwhile
- SQL `to_table()` only reads datasets the query lists, like plain table references
- Webhooks: `DATASET.REF.UPDATED` payloads go from the last head the receiver accepted (`old_hash`) to the
  dataset's head when the delivery is sent (`new_hash`), so a delivery after a failed one covers the missed
  range. After upgrading, a subscription may get one delivery covering changes since its last accepted one
### Fixed
- Resources: an update applied while the resource was being reconciled no longer fails the reconciliation
  with an internal error; the updated resource is reconciled instead
- Resources: deleting a resource before its reconciliation finished no longer fails the reconciliation
  with an internal error
- Webhooks deliver dataset updates missed right after subscribing, while paused or unreachable, or while
  the server was down, as one delivery once the subscription is active again
- Deleting a dataset also removes the flows of its webhook subscriptions, which kept running before
- The local disk cache of S3 metadata blocks writes entries atomically, so a failed or interrupted download
  no longer leaves a truncated block that breaks the node until the cache is cleared
- `ChangelogStream` keeps the input order of records, so several changes to one key in a chunk produce the
  correct state
- `UpsertStream` keeps the last upsert of a key in a chunk when the ingest configuration sets
  `datafusion.execution.target_partitions` above 1. `ChangelogStream` and `UpsertStream` sources ingest in a
  single partition regardless of that setting
- Collection updates are committed as a single block
- Collection entries are filtered by extra data and found by linked dataset using their current values
- SQL `to_table()` reads datasets at the query's pinned blocks and includes them in the query state
- SQL `to_table()` on a missing dataset is a bad query error instead of an internal error
- SQL queries can read datasets in subqueries inside expressions, such as scalar subqueries, `EXISTS`
  and `IN (SELECT ...)`, which previously reported the dataset as not found
- Concurrent uploads to a versioned file fail with a conflict instead of creating duplicate versions
- GraphQL `updateExtraData` on a versioned file without versions returns `UpdateVersionErrorNoVersions`
  instead of an internal error

## [0.270.0] - 2026-10-12
### Added
- GraphQL: `FlowEventRetryPolicyModified` flow history event, recorded when a waiting flow gets a new retry policy
### Changed
- Flow configuration and trigger changes now apply to an already waiting flow, not only the next one:
  - ingest, compaction and reset options and the retry policy apply until the first task is formed, so a
    retrying flow keeps its original retry policy; manual runs keep their options
  - a changed schedule moves a waiting scheduled flow earlier or later
  - a changed batching rule re-evaluates a derived flow waiting for inputs: it may run at once or wait longer
  - a stop policy already reached by consecutive failures stops the trigger at once
- Flow triggers, configurations, tasks and webhook subscriptions are loaded and saved in bulk (startup,
  pausing or resuming account flows, dataset deletion, flow listings) instead of one round-trip per item
- SQLite bulk writes (ReBAC relations, dataset blocks and dependencies, flow and task events) are checked at
  compile time
- Storage quotas no longer apply to admin accounts, even when set
- GraphQL (breaking): `AccountQuotasUsageStorage.limitTotalBytes` is nullable, null when storage is unlimited
- Service trait mocks use `mockall::automock` behind each crate's `testing` feature instead of hand-written
  `mock!` copies; `messaging-outbox` gained a `testing` feature
- Upgraded to `datafusion v55`, `arrow v59` and `sqlx v0.9`
### Fixed
- Multi-tenant workspaces work for OS user names that are not valid account names (`john_doe` on Linux,
  `_www` on macOS, `John Doe` on Windows): separators become `-` and other invalid characters are dropped.
  If nothing valid remains or the OS user is unknown, kamu asks for `--account` instead of using an
  `unknown` account. Names given with `--account` are used as typed and rejected if invalid
- `--account` with an unknown account is a usage error, not an internal error
- An older kamu on a database migrated by a newer version reports both schema versions and asks to upgrade,
  instead of crashing with "Migration failed: VersionMissing"
- A workspace with a newer layout version asks to upgrade kamu instead of suggesting
  `kamu system upgrade-workspace`
- SQLite: workspaces created before v0.267.0 failed to start with "One or more predefined accounts failed to
  register/update"; a migration repairs the stored account and legacy env-var resource IDs
- SQLite: indexing more than ~5,400 new blocks at once failed with "too many SQL variables"
- Pull or push into an existing dataset with a different ID fails with "Source and destination are different
  datasets" and both IDs, instead of a misleading divergence or invalid interval error; `--force` refuses
  such a dataset before transferring anything
- API server and Web UI: panics return a 500 response to browser clients instead of a failed request
  without details
- GraphQL: `CollectionProjection.entries(maxDepth)` above 64 returns an error instead of crashing the
  request; the argument description explains that depth counts from the root
- Flaky GraphQL flow process card ordering test

## [0.269.0] - 2026-10-06
### Added
- Agent harness for Claude Code and Codex:
  - hooks in `scripts/agents/` deny commands that discard uncommitted work and `SQLX_OFFLINE` overrides, ask
    before commits, pushes and `-p`-scoped cargo builds, refuse hand edits to generated files, require loading
    the governing skill before editing guarded paths, and run `rustfmt` plus rule checks on edited Rust
  - new skills: Rust style (required before any `.rs` edit), renaming a concept, adding a bounded context,
    prose and comments
  - `make lint-harness` (part of `make lint`, and run by CI on every PR) checks the hooks, skill registration
    and routing, and documentation links
- Flows: GraphQL lists the flows a completed flow started downstream (`FlowEventCompleted.downstreamFlows`,
  `Flow.downstreamFlows`), including history recorded before this release. Datasets the caller cannot read
  show only their ID, and webhook deliveries are shown only to dataset maintainers
### Changed
- Outbox and flow-system event delivery on Postgres wait for older in-flight transactions to commit before
  moving past them, so a long transaction delays delivery instead of risking a skipped message
- Agent guidance consolidated: `AGENTS.md` is the single source of rules, skills moved to `.claude/skills/`
  with `.agents/skills/` symlinks for Codex, and DEVELOPER.md gained an "Agent Harness" section
- Database migrations are forward-only: `make sqlx-add-migration` no longer creates down migrations
- Stricter Clippy policy: `match_wildcard_for_single_variants`, `wildcard_enum_match_arm` (no catch-all `_`
  arms over enums) and `allow_attributes_without_reason` are enforced workspace-wide; lint suppressions are
  `#[expect]` with a reason (halved in number), and `usize` casts use checked conversions
- GraphQL (breaking): `FlowActivationCauseDatasetUpdate.dataset` is nullable, null when the dataset was
  deleted or is not readable by the caller; the new `datasetId` is always set. `DependencyDatasetResult`
  and its variants are renamed to `DatasetAccessResult`, `DatasetAccessResultAccessible` and
  `DatasetAccessResultNotAccessible`, with the same fields
### Fixed
- Flows: enabling a transform trigger now detects inputs whose history was rewritten while the trigger was off
  (reset, reset to metadata, compaction), instead of treating the derived dataset as up to date. With recovery
  enabled for breaking changes, the derived dataset is reset to metadata and then rebuilt from its inputs.
- Concurrent modifications of flow triggers, flow configurations, account quotas and resources are detected
  instead of one writer silently overwriting the other
- Flows: the history of a flow activated by a now-deleted upstream dataset no longer fails to load, and it no
  longer reveals upstream datasets the caller cannot read
- Outbox and flow-system events of a transaction that commits after a later one no longer go undelivered
- Reactive flow triggers whose flow was pending at restart react to input changes again
- Flow configurations of a deleted dataset are no longer returned, and a dataset re-added with the same ID can
  be configured again
- Resource update activation causes are deduplicated against all earlier causes of a flow, not only the first
- Retry policies with a zero minimum delay or very long delays no longer panic; GraphQL rejects a minimum delay
  over `u32::MAX` seconds with a validation error
- Webhook delivery flows return an error instead of panicking on an unsupported event type or payload
- Unregistering a flow sensor no longer drops the routing of downstream sensors that listened to it

## [0.268.1] - 2026-10-01
### Fixed
- OpenTelemetry stabilization after upgrade
- CI: compile `observability` with all features to catch breakages in downstream-only features like `opentelemetry`

## [0.268.0] - 2026-09-30
### Added
- Prometheus metrics for background agents, with recommended alerts in `docs/internal/metrics.md`:
  - `wakeup_listener_last_heartbeat_timestamp_seconds`: heartbeat of every wakeup-driven agent's loop, recorded by
    the shared wakeup listener on start, every wait and every processed batch, labelled by agent
  - task agent: task duration by outcome (also counting finished tasks), queue wait, running task start time
  - flow agent: activations by outcome, activation delay
  - flows: duration and retries of completed flows by outcome (also counting them), aborted flows
  - flow system event agent: projector failing state
### Changed
- Task agent no longer polls the task queue when idle:
  - Postgres: tasks table notifies the agent via NOTIFY/LISTEN when a task is created or requeued
  - SQLite: incremental listening timeout approach, In-memory: explicit signals
- Flow agent no longer polls for due flows every `awaitingStepSecs`:
  - it sleeps until the nearest flow activation moment, and wakes up earlier when a flow gets scheduled
    (Postgres: NOTIFY/LISTEN on `flows`, SQLite: polling of flow events, In-memory: explicit signals)
  - `flowSystem.awaitingStepSecs` keeps its meaning of scheduling granularity, and also sets the retry
    delay for flows whose activation failed
  - due flows are loaded in pages of `backgroundAgents.batching.flowActivations` (default `20`), and
    each is activated in its own transaction
- Outbox consumers handling messages at once, across all producers, are limited by
  `backgroundAgents.concurrency.outboxConsumers` (default `1` for SQLite, `8` suggested for
  Postgres); previously unbounded, a burst could exhaust the database connection pool
- Postgres connection pool defaults to 20 connections (`database.maxConnections`), was 10:
  with 8 outbox consumers on Postgres, background agents alone may hold up to 12
- **Breaking config change:** background agents are configured in one top-level `backgroundAgents` section:
  - `minDebounceInterval` (default `20ms`, was `100ms`) and `maxListeningTimeout` (default `2s`) replace
    the per-agent settings in `outbox`, `flowSystem.flowSystemEventAgent` and `flowSystem.taskAgent`
    (the latter also dropping `checkingIntervalSecs`)
  - `batching.outboxMessages` and `batching.flowSystemEvents` replace `outbox.batchSize` and
    `flowSystem.flowSystemEventAgent.batchSize`
  - `flowSystem.flowAgent.*` settings moved one level up to `flowSystem.*`
- Extracted the wakeup detector abstraction from the messaging outbox into a standalone `wakeup-listener`
  utility crate (`WakeupListener`), as it's now shared by the outbox, flow system and task system agents.
  Implementations live in `kamu-wakeup-listener-{inmem,postgres,sqlite}` infra crates, with own unit tests.
  Flow and task system infra crates no longer depend on outbox infra crates.
  Postgres listeners share a single `LISTEN` connection via `PostgresNotificationHub`, instead of one each.
  SQLite listeners share a single polling loop via `SqlitePollingHub`, with one connection acquire per tick
  and a common backoff, instead of a polling timer each.
  In-memory stores signal channels through `InMemoryWakeupHub`, and every agent creates its own listener
  handle (`new_wakeup_listener()`), so several listeners can watch the same changes.
  Architecture is documented in `docs/internal/wakeup-listeners.md`
### Removed
- **Breaking config change:** MySQL/MariaDB support is dropped: `database.provider: mySql` and `mariaDB`
  are no longer accepted, use Postgres or SQLite instead.
  Removed `kamu-accounts-mysql`, `kamu-datasets-mysql` and `kamu-cli-e2e-mysql` crates, MySQL migrations,
  `sqlx-*-mariadb` Makefile targets and the MariaDB CI service
### Fixed
- Flow agent: a flow failing to activate no longer blocks activation of flows scheduled after it,
  and its partial writes (task, flow events) are rolled back instead of committed
- In-memory flow system event bridge: a projector that failed to apply a batch of events no longer
  skips those events on the next attempt
- GQL: `FlowTimingRecords.firstAttemptScheduledAt` is the time the flow's first task was scheduled,
  unset while the flow waits. It used to be the first planned activation time, which stays put when
  a manual run or satisfied batching activates the flow earlier, so run durations counted from it
  came out too short
- Task cancellation (e.g. aborting a flow):
  - a queued task is finished with the `Cancelled` outcome, instead of staying queued forever
  - a task cancelled while being taken is no longer started, nor stops the task agent
  - a running task is still stored as running until its run ends, so a restart meanwhile finishes it
    as `Cancelled` instead of leaving it running forever

## [0.267.0] - 2026-09-19
### Added
- **Resources Framework** - a new declarative, Kubernetes-inspired subsystem for managing server-side
  objects from manifests, implementing [RFC-018](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/018-iac-resource-framework.md).
  A manifest declares desired state (`$schema` + `headers` + `spec`); the server owns identity,
  timestamps, `generation` and status, then asynchronously reconciles the resource toward that state
  (`Pending` -> `Reconciling` -> `Ready`/`Failed`). This is the foundation for infrastructure-as-code
  workflows in Kamu, and the mechanism that configuration and future object types are built on.
- New CLI verbs for working with resources:
  - `kamu apply` - apply manifests from files, directories, or `--stdin`, in YAML or JSON.
    Renders a structured diff of what changed; re-applying an unchanged manifest reports
    `Unchanged` instead of a spurious update. Supports `--dry-run` to preview, and
    `--continue-on-error` to apply each manifest independently instead of as one transaction
  - `kamu get` - read one or many resources; `--revealed` opts in to sensitive values
  - `kamu summary` - per-type counts and reconciliation phase breakdown
  - `kamu list` and `kamu delete` now operate on resources in addition to datasets
- Flexible ways to address resources, shared by all of the above:
  - By type and name (`kamu get vs my-vars` or `kamu get vs/my-vars`), by ID, by bare UUID with no
    type, or by `%` wildcard to span every type
  - Short type aliases (`vs`, `ss`, `st`) alongside canonical names (`VariableSet`, `SecretSet`)
  - Label filtering with `-l/--label`, pushed down into the database rather than filtered in memory
- `kamu ctx` command group for named remote contexts - `add`, `use`, `list`, `delete`, `check`, and
  `api-resources`. The same commands run unchanged against a local workspace or a remote node, so
  resources can be managed remotely without a separate toolchain
- Full GraphQL API for resources: queries (`bySelectors`, `byRefs`, `handlesBySelectors`,
  `handlesByRefs`, `summary`, `renderManifests`, `supportedResourceTypes`) and mutations
  (`applyManifest`, `applyManifests`, `delete`). Batch applies run as a single transaction by
  default, so a rejected item rolls back its predecessors
- Extensible labels and annotations: resource types register schemas that canonicalize short names
  to stable URIs, validate values, and reject unknown URIs. Unknown short names are preserved as
  free-form with a warning
- Server-side validation and linting of manifests, with warnings for specs that are legal and
  storable but probably not what the author intended (a credential in a plaintext `VariableSet`,
  names that differ only by case, values with suspicious whitespace or unexpanded interpolation)
- Storage backends for Postgres, SQLite, and in-memory, with event-sourced history, soft-delete,
  optimistic concurrency, and strict per-account isolation
### Changed
- **Dataset environment variables and secrets are now resources.** The new `VariableSet` and
  `SecretSet` types replace the previous per-dataset env-var mechanism:
  - Existing `dataset_env_vars` rows are migrated automatically into managed `VariableSet` /
    `SecretSet` resources - no user action is required, and the previous GraphQL env-var API keeps
    working against the migrated data
  - Secrets are converted to an encrypted canonical form before the first durable write, and are
    never returned in plaintext unless explicitly requested
  - A dataset resolves its variables and secrets through resource labels, so one set can now serve
    several datasets instead of being copied per dataset
  - Deleting a dataset cleans up after itself: the auto-managed sets created for it are removed, and
    the now-dangling association is retracted from any other set that pointed at it, so no resource
    is left referring to a dataset that no longer exists
- A third resource type, `Storage`, ships as a prototype to validate the framework against a
  non-configuration object. Its shape and CLI surface are real, but it is not yet wired to actual
  storage provisioning
### Fixed
- `kamu pull` now expands dataset environment variables - `${{ env.KEY }}` was silently left
  unexpanded on a local pull, while the same dataset ingested correctly as a server flow
- `kamu system api-server gql-query` no longer panics on any query that reaches a dataset resolver -
  the command did not register the GraphQL dataloaders that the HTTP handler attaches
- Generated dataset names now respect the `DatasetName` length limit
- Container runtime no longer leaks containers that are killed before they finish starting - `run --rm` does not reap those, so they accumulated in `Created` state until the runtime could no longer start new ones
- SELinux presence detection if fixed and no longer spams warnings (#1692)
- CLI: `kamu completions` no longer panics when the output pipe is closed early, e.g. `source <(kamu completions bash)` (#1068)
- CLI: `kamu complete` no longer reports an internal error when the output pipe is closed early, and propagates other output errors instead of panicking (#1068)

## [0.266.1] - 2026-08-19
### Fixed
- Login, OAuth: login error if system (local) username matches GitHub username (#1684)

## [0.266.0] - 2026-08-13
### Added:
- `MySqlDatasetEntryRepository` has been implemented:
  - To fix a previously masked error w/ dataset searching in E2E tests
### Changed
- Revised approaches for handling predefined accounts (mostly `PredefinedAccountsRegistrator`) (#1674):
  - Now, every predefined password account has its own unique key, even for single-tenant workspaces
  - Stricter validation of predefined accounts
- New account IDs are derived from DID secret keys, not from names (#1674):
  - `DEFAULT_ACCOUNT_ID` has been removed; now we only use `TEST_ACCOUNT_ID` for testing, 
    which does not exist in the production code paths (affects new single-tenant workspaces)
- More strict typing in some places (using `Url` and `Email` instead of `String`) (#1674)
- The uniqueness of the DID secret for accounts and datasets is guaranteed (#1674)
### Fixed
- Return JSON responses for authentication policy errors (#1675)
- Restored decimal type support in DDL schema (#1670)
- Fixed the tests failing on Fedora (MQTT, ODFEngine) (#1674):
  - MQTT: `localhost` replaced w/ direct container host
  - ODFEngine: improved handling of the initial connection: due to the nature of proxying, 
               there is a very brief initial window during which the connection may be reset

## [0.265.0] - 2026-07-27
### Fixed
- Fixed a long-standing upstream issue in `MetadataBlock` flatbuffers encoding where `Timestamp` struct was encoded unaligned. This means that if you re-serialize existing blocks - they will have a different binary layout and different hashes than the old ones. Compatibility notes:
  - Reading old blocks still works fine
  - New blocks will be written with correct alignment
  - `MetadataBlock` manifest version is incremented to `3` to differentiate blocks with fixed layout
  - Simple and Smart Transfer Protocols were updated to transfer and commit binary block data unaltered (without relying on re-serialization to produce identical binary layout) - this ensures that synced blocks hash to the same value as at the origin even with slight serialization logic differences
- Verification logic error handling was improved to handle hash mismatches
### Changed
- Major reorganization of `odf::metadata` sub-crate for IaC changes (see [RFC-018](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/018-iac-resource-framework.md))
- Added codegen types and formats for many prototype IaC resources
- Upgraded to `datafusion v54.1`

## [0.264.0] - 2026-06-29
### Added
- Uniqueness constraint for wallet accounts
- HTTP endpoint for signing EIP-712 typed data
- Identity: secondary Secp256k1 private key
### Changed
- `DatasetActionAuthorizer::check_action_allowed()` now returns an error if the dataset is not found
- Optimization: vector ReBAC access classification is now performed in parallel

## [0.263.4] - 2026-06-01
### Fixed
- `observability`: fixed build when using the crate as an external dependency

## [0.263.3] - 2026-05-29
### Added
- Tracing will report when DB transaction is dropped without commit or rollback
- Tracing will report when HTTP request is aborted e.g. due to client disconnecting before receiving a response
- New `/system/probe` HTTP endpoint to simplify E2E testing of observability stack, panic reporting, and transaction handling

## [0.263.2] - 2026-05-27
### Fixed
- S3 PutObject hangup issue when invoked from /ingest API

## [0.263.1] - 2026-05-20
### Fixed
- Elasticsearch: added ID escaping for API requests

## [0.263.0] - 2026-05-16
### Added
- **Breaking:** The `read.schema` field now expects an ODF schema, replacing DDL schema with our unified format
  - DDL source schema can still be specified via `read.ddlSchema` but we recommend upgrading your datasets
  - GQL endpoints support reading ODF source schema
  - GQL `ReadStep::schema` now returns ODF schema, converting from `ddlSchema` if necessary
  - GQL `createCollection` and `createVersionedFile` endpoints now support `extraSchema` field that accepts ODF schema, the `extraColumns` field was deprecated in its favor
- GQL `Collection::entries` now support `maxDepth` for navigating entries as directory hierarchy
### Changed
- Added support for "short form" unions in ODF manifests:
  ```yaml
  fields:
    - name: foo
      type:
        kind: String
  
  # Is equivalent to
  fields:
    - name: foo
      type: String
  ```
- The `Timestamp`, `Time`, `Duration` ODF types now default to `Millisecond` precision and `UTC` time zone
- GQL `ReadStep` union is now an `interface`, providing easy access to `schema`
- GQL `SetDataSchema::schema` now defaults to `ODF_JSON` format instead of `PARQUET_JSON`

## [0.262.0] - 2026-04-22
### Changed
- Updated default RisingWave engine image that fixes Parquet compatibility bug

## [0.261.1] - 2026-03-30
### Changed
- Minio usage replaced with RustFS
- Large rework of smart transfer protocol tests:
    - polymorphic upload/download and comparison behavior depending 
      on the server's storage technology (lfs vs S3/RustFS)
- ODF feature slicing improved
- Dependency updates:
  - Datafusion 52 -> 53
  - AWS API unpinned, using the latest version
  - sha2 0.10 => 0.11
  - cron 0.15 => 0.16
  - async-openai 0.33 => 0.34
  - shapefile 0.7 => 0.8
  - rustyline 17 => 18
  - toml 1.0 => 1.1 (unpinned)
- Elasticsearch: got rid of Rust client in favor of direct REST API calls

## [0.261.0] - 2026-03-19
### Added
- Implemented flexible flow listing ordering at service level + 2 high-level ordering modes in GQL API.
### Changed
- ReBAC relation and dataset property updates now suppress redundant outbox messages and downstream dataset search reindexing when the effective authorization state remains unchanged.
- Extended test coverage for ReBac use cases and services
- Several major dependency upgrades:
   - alloy 1.5 -> 1.7
   - async-openai 0.32 -> 0.33
   - geojson 0.24 -> 1.0
   - jsonschema 0.40 -> 0.45
   - tokio-tungstenite 0.28 -> 0.29
   - toml 0.8 -> 1.0
   - strum 0.27 -> 0.28
   - ssi-caips 0.2 -> 0.3
   - vergen 8.3 -> 9.1
   - zip 3 -> 8.2
- Latest Rust nightly toolchain (March 19th, 2026)   

## [0.260.2] - 2026-03-04
### Changed
- Optimized Outbox Processing:
  - Replaced the busy-loop polling with a Postgres NOTIFY/LISTEN mechanism.
  - Introduced a reusable "Wakeup Detector" abstraction to handle storage-specific notifications 
      (PG NOTIFY, in-memory broadcasts, or SQLite timeouts).
  - Updated the Postgres schema with tx_id columns and notification triggers for both messages and consumptions.
  - Replaced legacy repositories with `OutboxMessageBridge`, utilizing vectorized queries to
      process multiple producer-consumer pairs simultaneously
- Enhanced outbox performance & concurrency:
  - Optimized message fetching using boundary-based lookups (tx_id, message_id), with tx_id as the primary ordering criterion.
  - Improved burst handling: The outbox now processes multiple consecutive batches upon awakening to clear backlogs faster.
- Outbox reliability & resilience improvements:
  - The outbox scheduler now ignores currently failing consumers to prevent processing stalls and head-of-line blocking.
  - Implemented a mandatory catch-up phase before entering the main event loop.
  - Significantly expanded test coverage for outbox logic and edge cases.


## [0.260.1] - 2026-02-25
### Added
- Search reset endpoint now allows specifying particular index names
- Search test coverage improvements:
  - Extended test coverage for Elasticsearch helpers
  - Added integration tests for Elasticsearch schema/alias/migration logic
  - Added test coverage for vector and hybrid search methods on the example of datasets,
     and using pre-generated real OpenAI semantic embeddings
### Fixed
- Default embeddings provider in CLI should be Dummmy, not OpenAI
- Inaccurate GQL schema extraction for `SetAccountQuotasResult` union

## [0.260.0] - 2026-02-17
### Added
- Flow states UX enhancements:
  - indicating if flow is currently running (tracking "running_since" field)
  - remembering when flow was manually paused (tracking "paused_at" field)
  - state listings should not include UNCONFIGURED processes by default,
     only if those are requested explicitly
  - manual healing of flow process auto-resumes stopped trigger
  - rollups support similar filters as listings
### Changed
- Test coverage for search embeddings cache: repository and service layer

## [0.259.1] - 2026-02-12
### Fixed
- Sync odf schema to accept odf format

## [0.259.0] - 2026-02-11
### Changed
- Synced with SKU branch extensions:
  - Account storage quotas
  - Improvements to collection entries and versioned files handling
  - Webhook trigger recovery job
  - GQL data loader corrections and access checks
  - Numerious little extensions and bug fixes

## [0.258.0] - 2026-02-09
### Changed
- Using new library for application config that:
  - Improves `kamu config` subcommand behavior
  - Accepts any case of enum variants (e.g. `provider: Postgres` and `provider: postgres`)
  - Uses concatenation for all array types when combining values from multiple configs
- Generating `resources/config-schema.json` and `resources/config-reference.md`
- User config now defaults to `$XDG_CONFIG_HOME/kamu/config.yaml` with config in user home still supported (#848)
- Config(s) location can be overridden using `KAMU_CONFIG=file1,file2` env var

## [0.257.3] - 2026-01-30
### Fixed
- ReBAC -> DatasetSearchUpdater failure when creating new dataset, before it's indexed

## [0.257.2] - 2026-01-29
### Changed
- Hybrid search flow improvements:
  - Smaller indexing bulk sizes during indexing to follow the progress
  - Simplified common fields generation via flags (is_banned, security, embeddings)
  - Implemented caching embeddings in the database and tracking stats for entity chunks and prompts
  - Telemetry improvements around hybrid search
  - Improved RRF custom explanation
### Fixed
- Bug fixes in hybrid search flow:
  - dealing with dummy encoder not returning anything for prompts: degrading to textual search
  - hybrid search also needs secondary sort criterias for textual part  

## [0.257.1] - 2026-01-27
### Fixed
- Eliminated several dependency loops
- Hotfix: Elasticsearch badly reacting on reset when there are no indices already
- Hotfix: Elasticsearch reset indices GQL API should use background catalog

## [0.257.0] - 2026-01-26
### Added
- Elasticsearch solution supports security aspects:
   - every indexed entity registers "visibility" and "principal_ids" fields, 
     and current subject's principals are propagated to queries
   - security filter is automatically attached to any user-defined filter
   - supporting full and incremental indexing of datasets with ReBAC data projected to Elasticsearch
- Elasticsearch solution now supports vector (semantic) and hybrid search:
   - pure vector search replaces QDrant use cases
   - hybrid search issues both textual and vector queries, and fuses the results via
       Reciprocal Rank Fusion (RRF) algorithm
   - the weights of textual and vector parts are customizable, but default to 1:1
### Changed   
- Enchancements to textual search:
   - clearly modeling search intent: full text over 1..N terms, autocomplete/prefix, phrase search
   - choosing proper multi-matching fields and customizing boosting coefficients for text fields,
      depending on their role and search intent
   - API for custom field role boosting
### Fixed
- Hotfix: do not put empty dataset documents into Elasticsearch during full reindexing.
- Hotfix: improved handling of `skipDatasetsWithNoDescription` and `skipDatasetsWithNoData` options when 
   processing incremental updates to datasets search indices
- Hotfix: handling 404 error from Elasticsearch when requesting non-existing document by ID
- Requests with invalid/expired tokens now returns unauthorized response

## [0.256.1] - 2026-01-17
### Added
- `SearchIndexerConfig` is respected both by natural and full-text search engine
- Ability to disable incremental full-text search indexing via config option
### Changed
- Upgraded core to `datafusion v52`
- Upgraded to `kamu-engine-datafusion v0.9.0` based on latest `datafusion`

## [0.256.0] - 2026-01-08
### Added
- Prototyped full-text search capabilities via `Elasticsearch`:
  - can be connected to external instance or launch an embedded container
  - prototyped schema descriptors, supporting multiple field types with different search capabilities, such as :
     - prose
     - identifiers
     - keywords
     - dates
     - numbers, 
     - booleans
     - ...
  - designed search schemas for accounts and datasets
  - automatic index creations and alias rotations for search schemas, with detection of mappings drift
  - accounts and datasets are indexed automatically on first launch or after explicit reset,
     as well as react to lifecycle changes incrementally (via handling outbox events)
  - prototyped query language, allowing:
     - textual prompts (simplistic, using `simple_query_string` algorithm for now)
     - filter expressions: ==, !=, <, >, <=, >=, in {}, prefix
     - filter combinations: AND, OR, NOT
     - sorting criterias: by field or by relevance, any combination
     - pagination controls
  - supporting fields sourcing (returning original document)
  - supporting highlights (explains which field matched)
  - supporting debug explanations of scoring
  - predefined capatilities regardless of schema:
     - title-based sorting (each schema specifies a field that should act like a title)
     - banning field (when set, the document is auto-excluded from read aliases matching search schemas)
  - testing mechanisms with Elasticsearch:
     - integration tests: creating temporary indices with a random prefix, cleaned at shutdown
     - e2e tests
     - CI support (separate `elasticsearch` test group, starting container on Github)
     - written solid coverage for accounts & datasets indexing and searching logic
  - temporary GQL endpoint for testing (gated with admin guard)
  - GQL endpoint to force reindexing at run-time
### Fixed
- Qdrant initialization works similarly to Elasticsearch solution, and avoids excessive reindexing  

## [0.255.1] - 2026-01-05
### Changed
- Upgraded `prost`, `tonic`, `flat`, `opentelemetry` to latest versions
- Switched to `dill v0.15.0`, weak catalog references instead of direct catalog loops.

## [0.255.0] - 2025-12-22
### Added
- Support for re-defining the `AddPushSource`
- New migrations to add account quotas table
### Changed
- GQL: `byIds` and `byRefs` endpoints will return results in the same order as inputs (including duplicates) to allow `zip`'ing them on the client side
- Schema nullability coercion now works for `List` field elements
- Dataset statistics indexer now runs datasets in parallel using per-dataset transactions

## [0.254.1] - 2025-12-08
### Fixed
- Fixed bug in applying projected offsets for flow states in a situation when delayed transaction
   commits events with higher event IDs than later started transactions, and they all are in the same fetched bulk

## [0.254.0] - 2025-12-05
### Added
- GQL: `set_trigger` allows to schedule `HARD_COMPACTION` flows
- `odf::DataSchema` now supports a `diff()` method that allows detailed comparisons between two schemas
- `SetDataSchema` event adds a limited supports for schema migrations, allowing to extend the schema with new optional columns
### Changed
- Refactoring: `ResolvedDataset` and `DatasetRegistry` moved to `kamu-datasets` domain
- Experiment: Introduce `WriteCheckedDataset` and `ReadCheckedDataset` types, 
    clearly indicating the access check on the resolved dataset was already performed
### Fixed
- Flow events now processed transactionally
- GraphQL endpoint errors now properly trigger transaction rollback

## [0.253.1] - 2025-11-24
### Changed
- GQL: `usage` section contains size measure unit

## [0.253.0] - 2025-11-24
### Added
- GQL: new entity `usage` for account which return full combined account statistic
### Changed
- GQL: `list_flows` accepts list of flow statuses for filtering
- Dataset statistics now stores information about object links
- GQL: `add_entry`, `move_entry`, `remove_entry` now retries in case of race calls

## [0.252.4] - 2025-11-10
### Changed
- Refactor: QueryService was split on 3 parts (queries, schema, and session context builder)
    + 2 extracted use cases (get schema and query data), clearly separating security checks from core operations
- Concurrent execution for OSO checks and related resource loads when N datasets are requested simultaneously
- KamuSchema: try reusing pre-resolved dataset, if hint is externally provided
- Improved telemetry for entity loaders and spawned load tasks
### Fixed
- Dataset statistics is now processed correctly without cached metadata

## [0.252.3] - 2025-11-10
### Changed
- Refactor: replaced `delete_account_by_name()` with `delete_account_by_id()` across repositories and services (#1442).
- Work with account and dataset names is fully case-insensitive, as required by ODF specification (#1442).
- Improved handling of nullable / optional data types:
  - Ingest merge strategies now preserve the optionality of columns
  - Data writer will attempt to coerce column optionality, returning errors if input data contains nulls in a required field
### Fixed
- Login method returns invalid credential error when login is invalid account name.

## [0.252.2] - 2025-11-03
### Changed
- Dataset increment now stored in flow task result to increase flow loading performance
### Fixed
- Executing init script for predefined accounts in parallel. Solves a noticeable slowdown 
   of CLI commands in multi-tenant workspaces
- Fixed S3 bucket listing issue when the number of child objects exceeds 1,000 records.   
- GQL: Optimization: apply DataLoader to solve N+1 problem for federation entity resolvers (#1434).

## [0.252.1] - 2025-10-30
### Fixed
- Hotfix: Event aggregation for flow triggers correctly works in `try_load_multi` method

## [0.252.0] - 2025-10-29
### Added
- New `try_load_multi` method for Aggregates which will always return result even if error occurs
### Changed
- Improved performance of iterating over `AddData` and `ExecuteTransform` metadata nodes:
   - these data-related blocks are stored in the database similarly to key blocks
   - supporting data nodes in hint-aware visiting algorithms similarly to key blocks,
      however, loading data blocks by pages of N events
   - `iter_blocks` family of algorithms also uses data events from the database to speed up
   - individual block accesses attempt to lookup in the database first, before going to storage 
   - the indexing happens automatically at startup, as well as incrementally after updates,
      while a need to index datasets is now detected via a single database query in anti-join style
- Audited existing uses of `iter_blocks` family of algorithms all over the project,
    and replaced a few detected irrational cases with faster approach
- Storing block hashes in binary form for data/key blocks and dataset references,
    while the original textual form of the hash was transformed into a virtual generated column
      (this requires upgrade to Postgres 18)
### Fixed
- Log warning instead of error for `flow_trigger_event` loading if record not found

## [0.251.3] - 2025-10-28
### Changed
- Ingest flow respects `has_more` flag and trigger follow up ingest flow
- Upgraded Rust toolchain to the latest version

## [0.251.2] - 2025-10-21
### Fixed
- Hotfix: merge error during polling ingest should be considered as unrecoverable failure
- Hotfix: running flow task should clear "next_planned_at" field in the process state
- Hotfix: ignore creation of remote repository for User scoped login

## [0.251.1] - 2025-10-20
### Added
- GQL: Added new `webhookSubscription::rotateSecret()` method to replace current secret
### Changed
- Webhook subscription secrets are now stored encrypted in the database
### Fixed
- Flow process state projections now directly handle flow scope removal events

## [0.251.0] - 2025-10-16
### Added
- Flow process state projection model and GQL API (individual flow badges, dashboard cards):
   - Flow process is a sequence of flow runs, and it's state is automatically projected
   - Flow badges are statuses of flow processes (primary process + associated webhook channels)
   - Flow dashboards are sortable and filterable card lists with pagination support
       that represent multiple automated flow runs and facilitate
       effective monitoring and triaging activities for the platform
   - Unaffected with manual launches, only represent automated processes
   - Higher level integration events model, which replaces `FlowProgressMessage`:
      - Notify about detected flow failure
      - Notify about change of flow process effective state
      - Notify separately about automatic stops (too high failure rate or unrecoverable error)
   - Projection decides on auto-stopping triggers and whether to schedule next periodic flows
   - Flow agent only invokes success propagation on task completion, and does not interfeer with scheduling logic.
   - Introduced `FlowEventCompleted` event that wraps the flow, and transports outcome + late activation causes
- Internal event-sourcing projection mechanism within the flow system:
   - Follows changes of 3 original event streams (flow configs, triggers, and runs)
   - Shared event identifiers between events of the source streams
   - Union-based view of merged flow stream (without physical copying)
   - Synchronizes projections based on the merged event stream
   - Postgres:
      - guaranteeing proper event ordering via transaction identifiers tracking
      - utilized LISTEN/NOTIFY mechanism to propagate changes
   - Sqlite: incremental listening timeout approach, no risk of event ordering issues
   - In-memory: using broadcast signals to notify about new events
   - Flow agent tests are now based on the similar projection mechanism instead of query snapshots
- Introduced abstraction for background agents: API server creates a collection of Tokio tasks
    instead of directly listing particular agents.
- Introduced automated outbox wiping procedure in Postgres   
### Changed
- Optimized database indices after large flow system refactoring
- Removed obsolete "allPaused" operation from triggers at dataset level
- Tests: refactoring - extracted common GQL harnesses for all flow tests
### Fixed    
- SQLX: avoid using untyped row interfaces like sqlx::Row|SqliteRow|PgRow

## [0.250.0] - 2025-10-14
### Added
- New `delivery_timeout` configuration for `webhooks_config`
### Changed
- Discontinued binary releases for macOS Intel architecture (see #1323) and Windows (as we only ever supported WSL2)
- Update `merge` crate version `0.1` -> `0.2`
- Removed `extra.graphql.enableArchetypeInference` config option that was added for compatibility during data migrations
- GQL: Apollo Tracing removed from response. To bring it back, add `x-trace-graphql=1` to request headers (#1402).
### Fixed
- `kamu pull`: perform pulling each dataset in separate transaction and allow to interrupt run and some pulls will be saved. 
  It also helps to keep ingest iterations progress saved even if some iteration failed
- Investigation: potential unstable ordering of dataset entry listings (#1405).

## [0.249.1] - 2025-09-25
### Fixed
- Introduced `engine.datafusionEmbedded.useLegacyArrowBufferEncoding` option that makes embedded `datafusion` batch query engine use contiguous buffer encoding (e.g. `Utf8` instead of `Utf8View`) for compatibility with older FlightSQL clients.

## [0.249.0] - 2025-09-23
### Changed
- GQL: Performance improvement via query vectorization for APIs (#1372):
  - `Dataset::by_ids()`;
  - `DatasetMut::by_ids()`;
  - `Account::by_ids()`;
  - `AccountMut::by_ids()`.
- Improved compatibility with EVM-based sources
- Upgraded to `datafusion v50`
- `kamu inspect`: speed-up of iteration through the metadata chain (#1384).
- `GQL: Dataset::metadata().current_push_sources`: significant speed-up through iteration 
  over key blocks stored in the database (#1384).
- General iteration optimizations based on the dataset type (root, derived). 
  Ability to disable hints during iteration (#1384).
- `SearchActivePushSourcesVisitor`, `SearchActivePollingSourceVisitor`: accounting for the evolution of data 
  sources (#1384).
- Experiment: beginning of `cheap_clone()` integration (#1366).

## [0.248.1] - 2025-09-11
### Fixed
- Crash on writing datasets with `List` field type

## [0.248.0] - 2025-09-09
### Added
- Introducing ODF Schema per [ODF RFC-016](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/016-odf-schema.md)
  - New schema format is supported in GQL and REST endpoints
- Initial support for `ObjectLink` extended type per [ODF RFC-017](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/017-large-files-linking.md)
  - Allows use of `ObjectLink[Multihash]` type in root datasets
  - Ingest will perform validation that linked objects exists in the data repository (i.e. must be uploaded first)
  - Ingest will produce an error on dangling reference and invalid `multihash` values
  - The summary of linked objects count and sizes will be written to `AddData` event under `opendatafabric.org/linkedObjects` attribute
- GQL: Introduced `currentArchetype` endpoint
- GQL: `Auth::relations()` for getting ReBAC triplets for debugging purposes.
- GQL: Vectorized access endpoints `Accounts::byIds`, `Accounts::byNames`, `Datasets::byIds`, `Datasets::byRefs`
- GQL: `Account::ownedDatasets` for accessing datasets owned by an account
- GQL: `Account::me` for accessing current account
### Changed
- `inspect schema` now defaults to ODF schema instead of DDL
- `SetDataSchema` events are now populated with ODF schema, with raw arrow schema deprecated
- `VersionedFile` and `Collection` dataset archetypes are now created with pre-defined schema that uses new `Did` and `ObjectLink` logical types
- GQL: `asVersionedFile` and `asCollection` endpoints now use `kamu.dev/archetype` annotation to check the dataset archetype
  - COMPATIBILITY: The existing datasets need to be migrated by applying new schema via commit API in order to be correctly recognized
- dep: `ringbuf` updated from `0.3` to `0.4`.
- Flows: each input contribution to batching rule is reflected as an update of start condition,
   so that flow history may show how many accumulated records were present at the moment of each update
- GQL: `Search::query()`: case insensitive search.
- `images/kamu-base-with-data-mt`: make datasets public by default (#1263).
### Fixed
- Crash when multiple unlabeled webhook subscriptions are defined within the same dataset
- Restrict dataset creation with duplicate transform inputs.
- `DependencyGraphImmediateListener`: fixed a message processing race condition (#1263).
  - Parallel processing message of one type, in the case of handlers that were dependent on each other, 
    could lead to incorrect formation of the upstream/downstream dependency list 
    when pulling/pushing existing remote datasets. 
-  `OsoDatasetAuthorizer::classify_dataset_ids_by_allowance()` (#1263).
  - Fixed a bug that returned an empty `unresolved_resources` list 
    when there were no dataset entries. This could happen when pulling a dataset 
    that had upstream dependencies but no dependencies itself.

## [0.247.0] - 2025-08-28
### Added
- Extended support for webhook delivery errors, differentiating between:
    - connection failure
    - response timeout
    - bad status code in response
- Improved handling of task failures in the flow system:
    - differentiating between Paused (by user) and Stopped (automatically) flow triggers
    - a flow trigger is stopped after a failed task, if a configured stop policy is violated:
        - N consecutive failures (N >= 1)
        - never (schedules next flow regardless of failures count)
    - GQL API to define stop policy for a flow trigger
    - webhook subscriptions are automatically marked as Unreachable if a related flow trigger is stopped
    - GQL API to reactive webhook subscription after becoming Unreachable
    - task errors can be classified as "recoverable" and "unrecoverable":
        - retry policy is not applicable when encountering an unrecoverable error
        - similarly, flow trigger is immediately disabled when encountering an 
          unrecoverable error, regardless of stop policy associated
        - recoverable errors are normally related to infrastructural and environment issues 
            (i.e., unreachable polling source address, failing to pull image, webhook delivery issue)
        - unrecoverable errors are related to logical issues, and require user corrections
            (i.e. bad SQL in a query, bad schema, referencing unexisting secret variable)
### Changed
- Revised meaning of flow abortion:
    - flows with scheduled trigger abort both the current flow run, and pause the trigger
    - flows with reactive trigger abort current run only
- Refactoring:
  - Added new `UpdateAccountUseCase` and replace usage of similar methods
  - `PredefinedAccountRegistrator` now uses `UpdateAccountUseCase` methods instead of `AccountService` methods
- Moved versioned file logic from GQL level to `use_case`
- Collection datasets will ignore add and move operations that don't change the entry path, ref, or extra attributes and return `CollectionUpdateUpToDate`
### Fixed
- Derived datasets transform event correctly resolved with unaccessible inputs

## [0.246.1] - 2025-08-20
### Fixed
- Improved idempotence of flow sensors registration for transform and webhook flows
- Flow triggers not issuing duplicate update events unless their pause status or rule is actually modified
- Flow agent should not attempt startup recovery until dependency graph is loaded
- Extended telemetry for flow dispatchers and sensor operations

## [0.246.0] - 2025-08-20
### Added
- Webhooks are integrated into the Flow system, and support retries:
  - Webhook delivery is now a kind of a flow
  - Webhook delivery for dataset updates is associated with datasets, 
    thus can be filtered in the flow history as related to the dataset,
    so that updates and notifications are visible on the same page in the execution order
  - Enabling, pausing, resuming webhooks is mapped to flow trigger operations
  - Webhook payload is formed at the moment of task scheduling, thus can buffer multiple
     intermediate updates to the interested dataset
  - The updates to the interested datasets that arrive after a webhook task is scheduled
     initiate next execution of the flow, which would run immediately after the current one
     with respect of standard throttling conditions
  - Webhook payload for dataset updates indicates whether a breaking change has happened
  - GQL support for webhook-related flows
  - Webhook deliveries are retryable by default (via a system-wide policy setting)
### Changed
- Batching rules for derived datasets have been revised and extended:
  - Immediate (activate on first input trigger unconditionally) vs Buffering mode (non-zero records count, timeout)
  - Explicit configuration whether the derived dataset should be reset to metadata if input has a breaking change
  - Compaction and reset flows no longer consider ownership boundaries, and affect downstream datasets with enabled updates
  - No more "recursive" options in compaction and reset flows. Propagating breaking change according to general rules instead.
- Refactoring: flow system is fully decoupled from specific resource domains, and concentrates on orchestration logic only:
  - Flow trigger instances converted into more abstract "activation cause" objects indicating source of change
     and basic change properties (new data, breaking change)
  - Flow scopes became type-erased JSON objects, with type-specific interpreters of attributes encapsulated in adapters
  - Dataset-specific details of resource changes encapsulated in the adapter:
     - supporting 4 types of sources for datasets: upstream flow, http ingest, smart protocol push, external change detection
  - Introduced concept of dynamic flow sensors:
     - Sensors are responsible for reacting to resource changes in flow type specific manner
     - Sensor for derived datasets listens for input changes and decides on executing trasnform vs reset to metadata flow
     - Sensor for webhooks dataset updates listen to monitored dataset, and schedule webhook delivery flows
     - Sensors lifetime is bound to enabled periods of flow triggers
     - Sensor dispatcher maintains dependencies between sensors and input events
  - Transform flows are no longer launched at startup or at trigger enabling point unless there is new input data available
  - Extracted "reset to metadata" into a separately managed flow type to avoid confusion
  - Reworked database API for the flow system to provide resource-agnostic abstraction and preserve index-level effeciency.
  - Important note: flow, task, and outbox history will be reset with this update
- Refactoring: simplified structure of webhooks domain:
  - `WebhookEvent` entity flattened into `WebhookDelivery`, since it can no longer be reused for multiple subscriptions
  - Fixed handling removal of webhook subscription while flows are pending.

## [0.245.5] - 2025-08-15
### Fixed
- GQL playground autocomplete in anonymous mode

## [0.245.4] - 2025-08-13
### Added
- GQL: `dataset_metadata`: Added new method `MetadataProjection` to get `[MetadataExtendedBlock]` filtered by types and range
### Fixed
- GQL: `add_entry`: Return CASError if expected head not found
- Return bad request response for requests with empty bearer authentication token

## [0.245.3] - 2025-07-29
### Fixed
- GQL playground is accessible in anonymous mode
### Changed
- GQL: `search` also filters dataset by id

## [0.245.2] - 2025-07-19
### Added
- Made `observability` crate compatible with `tracing-error` to pave the road for more informative error.

## [0.245.1] - 2025-07-17
### Fixed
- Performance regression: avoid loading full task model in flow listings, list of IDs is enough

## [0.245.0] - 2025-07-16
### Added
- Flow system extended with retry policy support:
  - Retry policy model: includes number of attempts, base delay, and four delay growth functions
  - Retry policies can be associated with flow configurations
  - A retry policy snapshot is selected for each scheduled flow. If defined, it's used to relaunch a failing task after calculating the appropriate delay based on the configured policy
  - GQL API extensions for retry policies, along with related task-level and flow-level attributes to populate the UI.
### Changed
- Optimized GQL API for flow listings by including already resolved `SetPollingSource` and `SetTransform` event copies into flow descriptions, eliminating the need for costly secondary queries from the UI.
- Significantly reworked flow configuration and triggering GQL API for improved ease of use and maintainability

## [0.244.2] - 2025-07-15
### Added
- Migration to update flow event payloads
### Fixed
- Fetching list of flow triggers and configuration stuck

## [0.244.1] - 2025-07-11
### Fixed
- `AuthPolicyLayer` correctly works for FlightSQL

## [0.244.0] - 2025-07-11
### Added
- New configuration property `allow_anonymous` which is true by default. And turnoff anonymous mode for API endpoints.

## [0.243.1] - 2025-07-09
### Fixed
- SQLite-specific crashes on account flow listings

## [0.243.0] - 2025-07-07
### Added
- GQL: `AccountsMut::create_wallet_accounts()` (#1287).
- GQL: `CollaborationMut::apply_account_dataset_relations()` (#1287).
### Changed
- Major refactoring of flow & task systems:
  - Fully unplugged the flow and task systems from `kamu-core` and removed all domain-specific couplings.
  - Flow/task adapters moved into separate crates and adapters split by target domain for improved modularity.
  - Task runners and planners isolated from the main task system; extracted and decoupled services for clearer interfaces.
  - Decoupled `FlowOutcome` from direct error details; error details now accessed from associated tasks.
  - Removed duplicate `FlowResult` hierarchy, standardized on propagating `TaskResult`.
  - Refactored `TaskResult` and `TaskError` types for improved clarity and maintainability.
  - Introduced flow-type specific dispatchers responsible for creating logical plans of tasks and propagating dependent flows.
  - Replaced flow keys with flow bindings without hard-coded flow types for triggers, configs, and flows
  - External data changes are now handled by an ingest dispatcher instead of the flow agent.
  - Reduced boilerplate in `LogicalPlan`, `TaskDefinition`, `TaskResult`, and `TaskError` using macros.
  - Extracted `FlowRunService` from `FlowQueryService` for clearer separation of responsibilities.
- Improvements in event sourcing aggregates:
  - Optimized event sourcing aggregate loading by supporting loading via reference.
  - Simplified aggregate multi-load functions for improved efficiency.

## [0.242.1] - 2025-06-19
### Fixed
- `PredefinedAccountsRegistrator`: during account synchronization, update password hash as well.

## [0.242.0] - 2025-06-17
### Added
- `kamu system api-server gql-query`: support for authorization and, as a result, mutation requests (#1273).
- GQL: `AccountMut::modifyPasswordWithConfirmation()`: for user's password change (#1277).
- `UIConfiguration`: added `min_new_password_length` parameter (#1277).
### Changed
- Panic's now also logs a correct tracing message.
- `kamu`: improved logging, especially in failure cases (#1273).
- `kamu --account <NAME>`: added checks for account existence (multi-tenant mode) (#1273).
- `kamu init`: flush database after successful command completion (#1273).
- Upgraded to `datafusion v48`
- Configuration, predefined accounts: `password` field is now mandatory (#1277).
- `kamu`: a start-up job by `PredefinedAccountsRegistrator` will be called earlier, right after creating
  `base_catalog` (#1277).
### Fixed
- `CreateAccountUseCaseImpl`: added sending `AccountLifecycleMessage`.
- Renaming `provider_identity_key` field with account name for password accounts.
- User in single-tenant mode now has administrator privileges (#1273).
- `DeleteAccountUseCaseImpl`: complete deletion of datasets, not just database entries (#1273).
- `kamu system api-server gql-query`: authorization based on the current subject (#1273).

## [0.241.1] - 2025-06-06
### Fixed
- Account name in password hashes table should be updated as well during a rename

## [0.241.0] - 2025-06-06
### Added
- Support renaming accounts via GraphQL API:
  - automatically actualizes dataset entries (denormalized account names)
  - automatically updates alias files in ODF storage layer
  - properly handling account renames when it's initiated by updates to predefined configuration
### Fixed
- Missing length validation for webhook subscription labels.
- Unexpected webhook label duplication for empty labels.

## [0.240.1] - 2025-06-04
### Changed
- Updated `sqlx` crate to `0.8.6`, Vol. 2.
### Fixed
- `web3-wallet` authorization provider: interactive login use case support (Device Flow). 

## [0.240.0] - 2025-06-02
### Added
- `kamu --show-error-stack-trace`: Added an argument to show stack trace in case of an error during command execution.
- Implemented a new authorization provider for Web3 EVM-based wallets (`web3-wallet`):
  - Flow authorization is based on the ERC-4361 (Sign-In with Ethereum) standard.
  - Any browser that supports EIP-1193 (Ethereum Provider JavaScript API) can be used for authentication.
  - Signature verification is based on ERC-191 (Signed Data Standard).
### Changed
- GQL: search also matches entries by account name.
- GQL: `Account::account_provider()` returns `AccountProvider` instead of string.
- GQL: `Auth::enabled_login_methods()` renamed to `Auth::enabled_providers()` returns `Vec<AccountProvider>`.
- GQL: `AuthMut::login()` takes `AccountProvider` as argument instead of string.

## [0.239.0] - 2025-05-26
### Added
- Prototype of webhooks support:
   - webhooks are sent for dataset update events
   - GQL API to subscribe, update, pause/resume, and remove subscriptions
   - webhook events are recorded per business event via outbox bridge
   - webhook events that match enabled subscriptions get scheduled in the task system
   - webhooks are attempted with at most 10s timeout, but no retries are supported yet
   - webhook request and delivery headers and content are saved for future debug purposes
   - webhook messages are signed in the spirit of webhook signatures (RFC 9421) and content digests (RFC 9530)
### Changed
- Extended create dataset GQL results with isSuccess
- GQL: versioned files return `contentLength` field
### Fixed
- GQL: all dataset mutations require logged-in users

## [0.238.0] - 2025-05-22
### Added
- GQL: Added new scalars: `Email`, AccountPassword`.
- GQL: Added `AccountMut::delete()`.
- GQL: Collection API: Add `ExtraData` scalar to validate incoming data.
### Changed
- DB: Removed FK for `did_secret_keys.creator_id` 
- DB: Added missing triggers for deleting account rows (`ON DELETE CASCADE`) 
    for related tables (`accounts_passwords`, `access_tokens`, `dataset_entries`).
- GQL: `AccountMut::modifyPassword()`: no longer accepts the `accountName` argument.
- GQL: `AccountMuts::createAccount()`: method moved from `AccountMut`.
- Refactor:
  - Remove password logic from `AccountService` level.

## [0.237.0] - 2025-05-14
### Added
- GQL:
  - New `createAccount()` method to create a new account, method is available only for admins
      and user's with `can_provision_accounts` ReBAC properties.
  - New `modifyPassword()` method to change password for an existing account, method is available only for admins.
- New repository `DidSecretKeysRepository` where stored all encrypted private parts of created accounts and datasets.
### Fixed
- The dependency graph is less sensitive to requests that come too early, before the dataset node is created.

## [0.236.0] - 2025-05-09
### Added
- New REST endpoint `/system/info` and GQL endpoint `buildInfo` that return application version and build details
- New experimental "Versioned File" dataset archetype that simplifies using ODF datasets for storing versioned history of binary content
- New experimental "Collection" dataset archetype that allows organizing other ODF datasets into hierarchical collections similar to directory structure
### Changed
- Upgraded to `datafusion v47.0.0` and latest `arrow`, `object-store`, and `flatbuffers` versions
- Commands and APIs that query data are now more tolerant to the situation when dataset is empty and doesn't have a schema yet and will return results with empty rows and columns instead of returning errors
### Fixed
- Crash on push/pull over TLS connection (#1231)
- Patched `GQL DatasetFlowTriggers::all_paused` to use similar optimization as account flow views

## [0.235.0] - 2025-04-24
### Added
- `kamu-adapter-http`: Introduced the `from_catalog_n` macro for easier dependency extraction from the catalog.
### Changed
- More flows listing speedup:
  - Using batch query to count datasets with flows belonging to an account
  - Checking if all triggers of given list of datasets are paused via 1 SQL query
- Device Flow:
  - Summary: for interactive login, replace the Loopback Redirect Flow mechanism with Device Flow Authentication, 
      which enables operation in the most secure and restrictive browsers.
  - If the login link cannot be opened on the current device, you may copy it to any browser 
      and complete the interactive login on another device.
  - HTTP API: Added endpoints implementing [RFC 8628: OAuth 2.0 Device Authorization Grant](https://datatracker.ietf.org/doc/html/rfc8628):
    - `POST platform/token/device/authorization`;
    - `POST platform/token/device`.
- `kamu-adapter-http`: platform handlers moved to a separate folder.

## [0.234.0] - 2025-04-23
### Changed
- Pin version for `aws-sdk-s3` crate version, that includes breaking changes
- Update all minor versions of other crates
- Cleanup duplicate image
- Denormalization: `DatasetEntry` now contains a copy of owner's account name
   for faster dataset handle resolutions without extra round trip to database
- Speedup of account flow runs listing   

## [0.233.4] - 2025-04-22
### Changed
- Forcing warmup of dataset ids listing cache on startup

## [0.233.3] - 2025-04-21
### Fixed
- Reverted `sqlx` upgrade that was breaking the release build

## [0.233.2] - 2025-04-19
### Changed
- Updated `sqlx` crate to `0.8.5`
### Fixed
- Revert breaking build changes

## [0.233.1] - 2025-04-19
### Changed
- Outbox: Added new param in consumer metadata `initial_consumer_boundary` which allow new consumer to not process all messages, but start from latest one
### Fixed
- `kamu init`: in case of using `--pull-images` argument, fixed unclear error with not found file.
- CLI commands: Trigger `outbox_agent` method only for commands that require it.
- S3 get_stored_dataset_by_id operation takes advantage of in-memory datasets listing cache

## [0.233.0] - 2025-04-09
### Added
- Automatically indexing key dataset blocks in the database for quicker navigation:
   - indexing all previously stored datasets at startup
   - indexing new changes to datasets incrementally, whenever HEAD advances
- Metadata chain visiting algorithm can now use the key blocks cached in the database
   to efficiently implement iteration over key blocks, when data events are not needed
### Changed
- Upgraded to latest version of `dill=0.13`
### Fixed
- SQLite repository tests were excluded from "make test-fast" mode by a mistake

## [0.232.0] - 2025-04-07
### Added
- New `engine.datafusionEmbedded` config section allows to pass custom DataFusion settings when engine is used in ingest, batch query, and compaction contexts.
- GQL: `Datasets::role()`: returns the current user's role in relation to the dataset
- GQL: `DatasetsMut::create_empty()` & `DatasetsMut::create_from_snapshot()`: alias validation in multi-tenant mode.
### Changed
- GQL: `DatasetsMut::create_empty()` & `DatasetsMut::create_from_snapshot()`: `dataset_visibility` is now mandatory.
- `kamu push/pull` command with `--force` flag now does not allow overwriting of seed block
### Fixed
- Multiple performance improvements in batch queries to avoid unnecessary metadata scanning.
- New `PushIngestDataUseCase` and used it in Http `/ingest` handler and `ingest_command`.
- Semantic search will return empty result on empty prompt instead of error.
- Smart transfer protocol: show invalid Interval error instead internal error.

## [0.231.0] - 2025-03-31
### Added
- `kamu login {password,oauth}`:
  - Saving the repository is the same as in `kamu login` 
  - Add `--repo-name` & `--skip-add-repo` arguments to control the save settings of the remote repository
  - Trigger dependent dataset flows on Http `/ingest` and on smart transfer protocol dataset push
### Changed
- `DatasetSummary` files replaced with `DatasetStatistics` stored in the database
     and updated synchronously with the HEAD reference updates
- Statistics is automatically pre-computed for all existing datasets on first use
- `DatasetHandle` and `DatasetEntry` now contain dataset kind marker
- Provenance service and pull request planner fetch dependencies from the graph
- Implemented caching layer for `DatasetEntry` within the currently open transaction
- Private Datasets:
  - HTTP: Return 403 if the user does not have write permission while having read permission
  - GQL: `DatasetsMut::by_id()`: Return access error 
      if the user does not have write permission while having read permission
  - GQL: Operations on dataset environment variables require at least a maintainer role
  - `kamu search`: Private accessible datasets are included in the search results
- E2E: Removed `inmem` tests that almost duplicated `sqlite` tests
- E2E, `kamu-cli-e2e-repo-tests`: remove a `kamu-cli` dependency that did not cause the `kamu-cli` binary to be rebuilt
- Tests, DI: Check also for sqlite dependencies
### Fixed
- Flow GQL Api: 
  - Correctly returns batching rule with `0` value
  - Improved message for unknown description message

## [0.230.0] - 2025-03-25
### Added
- Private Datasets, access sharing:
  - ReBAC: there can be only one role between a subject (account) and an object (dataset)
  - ReBAC: Added `RebacDatasetRegistryFacade` to simplify work with authorization validation
  - GQL: CRUD Collaboration API
  - GQL: Implemented API for searching by account name
  - OSO: Added `maintain` & `own` permissions in addition to `read` & `write`
### Fixed
- Flow APIs: correctly returns response for dataset with cleaned blocks
- Private Datasets:
  - GQL: Correct processing of access permissions when viewing flows of another account

## [0.229.0] - 2025-03-24
### Added
- Experimental support for `ChangelogStream` and `UpsertStream` ODF merge strategies.

## [0.228.1] - 2025-03-23
### Added
- Semantic search:
  - More configuration options for indexing, allowing to skip datasets without descriptions or no data.
  - Overfetch is now configurable
  - Service will make repeated queries to the vector store to fill the requested results page size.
### Changed
- Flow: Updated the `BatchingRule` trigger to accept 0 for both properties(`min_records_to_await` and `max_batching_interval`), enabling dependency flow execution even when no data is added to the root dataset.
### Fixed
- HTTP & GQL API: Fixed internal error when query contains an unknown column

## [0.228.0] - 2025-03-19
### Added
- DB: utilities for working with bind parameter placeholders
- DB-backed dataset references: they are now stored in the database, supporting transactional updates.  
- Ensured short transaction length in ingest & transform updates and compaction tasks.  
- Dataset Reference indexing to build the initial state of the dataset references.  
- Implemented in-memory caching for dataset references that works within the current transaction
### Changed
- Replaced default GraphQL playground with better maintained `graphiql` (old playground is still available)
- Improved API server web console looks
- Upgraded to `datafusion v45` (#1146)
- CI: terminate tests after 5 minutes of execution
- GQL: cleaning up unnecessary `dummy` fields where it can be avoided
- GQL: improve performance by adding shared query state (for query and mutation requests)
- Cleaning up unnecessary `.map_err()` constructs
- DB: cleanup of unnecessary allocations during parameter bindings
- Various small refactorings extracting common methods (e.g. `PaginationOpts::from_page()`)
- Dependency graph updates are improved for transactional correctness.  
- Setting dataset references is now the responsibility of computation service callers. 
- Extracted ODF dataset builders for LFS and S3 to allow for custom implementations.  
- Improved tests for dataset use cases.  
### Fixed
- REST API: `GET /datasets/{id}` returns account data as it should 
- If dataset creation is interrupted before a dataset entry is written, 
   such a dataset is ignored and may be overwritten

## [0.227.1] - 2025-03-14
### Fixed
- Trigger activation during flow throttling correctly save next activation time

## [0.227.0] - 2025-03-13
### Added
- `kamu search` now supports `--local` flag which will use natural language search on datasets in the local workspace (#1136)
  - To use this feature you'll need to configure the OpenAI key in kamu config or set it via `OPENAI_API_KEY` env var
  - By default, uses [Qdrant](https://qdrant.tech/) vector database spawned per command in a container
### Fixed
- `kamu sql server` now works again inside containers (e.g. jupyter)

## [0.226.5] - 2025-03-10
### Fixed
- Prometheus metrics, S3: fixed `storage_url` label values

## [0.226.4] - 2025-03-07
### Changed
- Simple Transfer Protocol & Smart Transfer Protocol use `AppendDatasetMetadataBatchUseCase`
- SQLite: protection against database locking, in case of parallel execution of `kamu` commands.
  - Based on `journal_mode=WAL`
- GQL: speeding up work by reducing allocations
### Fixed
- API server correctly logs unknown routes
- GQL: `Search::query()`: fix regression resulting in unstable ordering of search results
- Fix JSON encoding of `BinaryView` and `Utf8View` data (#1127)


## [0.226.3] - 2025-02-27
### Changed
- `kamu login`: only one argument `--user` (root) is left, other arguments (from subcommands) are removed
### Fixed
- Demo Jupyter start-up failure

## [0.226.2] - 2025-02-26
### Added
- New `FlowSystemConfig` structure in `CLIConfig` which allows 
    to configure `flow_agent` and `task_agent` services 
    with next options `awaiting_step_secs` and `mandatory_throttling_period_secs`
### Fixed
- Single-tenant mode:
  - `kamu add`: public default visibility, unless otherwise specified
  - `kamu pull`: public new default visibility, unless otherwise specified
- Simple Transfer Protocol:
  - Respect the visibility option
  - Updating the dependency graph during block processing

## [0.226.1] - 2025-02-25
### Changed
- New Jupyter image 0.7.1, which can handle v6 workspace layout

## [0.226.0] - 2025-02-24
### Added
- Externally configurable Argon2 hashing mode (minimal settings to speedup e2e tests)
### Changed
- Unified dataset repository format:
  - both LFS and S3, regardless of tenancy config, now organize storage folders solely by dataset ID
  - workspace migration to new repository format (v6) is fully automatic
  - the role of "info/alias" file was reduced only for recovery purposes, 
      the dataset alias resolutions now happen in database only
  - ODF storage unit implementations (LFS, S3) only deal with dataset identifiers:
    - no more dependency on accounts or tenancy configuration
    - S3 cache now considers identifiers of stored datasets only
    - moved them to ODF crate
    - reading HEAD is a must for storage iteration
    - removing HEAD is a first step of dataset deletion
  - `kamu-datasets` domain now has own error and result structures layer, separate from ODF basics
  - Rename operation does not touch a storage unit, became solely a database operation
  - workspace version checking now takes startup job dependencies into account
### Fixed
- Less linear search in in-mem entry repository

## [0.225.3] - 2025-02-24
### Fixed
- E2E: `repo-tests` crate again contains the `kamu-cli` dependency, but as an optional one
  - This way we can correctly reuse the tests in the `kamu-node` repository without affecting the build time
  - It also fixes `make sqlx-prepate` developer command

## [0.225.2] - 2025-02-24
### Added
- Added prometheus metrics for AWS SDK S3 calls
### Changed
- E2E: make `repo-tests` crate independent from `kamu-cli` crate

## [0.225.1] - 2025-02-23
### Fixed
- Fixed arrow `BinaryView` incorrectly being treated as incompatible with `Binary` fields during dataset schema compatibility checks (#1096)

## [0.225.0] - 2025-02-20
### Added
- Added [common-macros](src/utils/common-macros) crate containing macros of general use
  - `kamu list`: display dataset visibility in multi-tenant
  - `kamu pull`: added `--visibility private|public` argument to specify the created dataset visibility
### Changed
- Improved/added trace for repositories & GQL to contain not only the method name but also the structure name
### Fixed
- Restoring OData API tolerance to trailing slashes
- OData API: fixed crash when accessing private dataset

## [0.224.0] - 2025-02-18
### Added
- The usage of local database (SQLite) is activated by default for all single tenant workspaces
### Fixed
- Improved error message for SQL parsing method for queries which includes invalid or reserved keywords
- Fixed false-positive panic ("There cannot be predefined users in a single-tenant workspace") 
    if a `kamu` subcommand that doesn't require workspace found a multiuser `.kamuconfig`
  - For example, before attempting to initialize a workspace or attempting to invoke autocomplete in shell 

## [0.223.0] - 2025-02-13
### Added
- Increased test coverage of the code responsible for access checks
### Changed
- Restructured responsibilities between core and dataset domains upon key dataset CRUD use cases:
  - 8 use cases moved from `core` to `kamu-datasets` domain
  - no longer using outbox for "Renamed" and "DependenciesUpdated" events in datasets, 
      these became internal aspect inside `kamu-datasets` domain
  - simplified creation and commit result structures as they no longer transport new dependencies
  - revised many integration tests:
    - flow system no longer uses real datasets
    - HTTP and GQL use real accounts and dataset entries
- Moved several account-related routines from `AuthenticationService` to `AccountService`, 
  the authentication services have focus only on JWT token and login flows
- Upgraded to `datafusion v45` (#1063)
### Fixed
- GQL metadata query now correctly returns dataset aliases for `SetTransform` event in multi-tenant mode
- Handle panic errors in `kamu inspect lineage -- browse` command
- Improved result messages for `kamu system diagnose` command

## [0.222.0] - 2025-02-06
### Added
- New `AccessTokenLifecycleMessage` outbox message which produced during access token creation
### Changed
- `kamu pull` command now can be called with passing `<remote_repo>/<dataset_name>` arg
  and pull url will be combined automatically 

## [0.221.1] - 2025-01-31
### Fixed
- Private Datasets:
  - Validation `SetTransform` event (input datasets): IDs are used for accessibility checks. 
      Aliases are used only to generate an error message.
  - `OsoDatasetAuthorizer`: readiness to handle duplicates when filtering

## [0.221.0] - 2025-01-29
### Added
- GQL support to query and update email on the currently logged account
- Account registration sends `AccountLifecycleEvent` to `Outbox`
### Changed
- Emails are mandatory for Kamu accounts now:
  - predefined users need to specify an email in config
  - predefined users are auto-synced at startup in case they existed before
  - GitHub users are queried for primary verified email, even if it is not public
  - migration code for the database existing users

## [0.220.0] - 2025-01-27
### Changed
- Private Datasets:
  - GQL, `DatasetFlowRunsMut::trigger_flow()`: added check of input datasets for accessibility for `ExecuteTransform`
  - GQL, `TransformInput::input_dataset()`: dataset may not be accessible
  - GQL, `MetadataChainMut::commit_event`: added check of dataset inputs for availability for `SetTransform`
  - HTTP: added access check for the dataset router (`DatasetAuthorizationMiddleware`), affected:
    - `POST /{dataset}/ingest`
    - `GET /{dataset}/metadata`
    - `GET /{dataset}/tail`
  - HTTP, `GET /datasets/{id}`: access check corrected
  - HTTP: replaced access errors with not found errors
  - CLI, `kamu pull`: replaced access errors with not found errors
- Continued work on use cases extracting:
  - `ViewDatasetUseCase`
  - `EditDatasetUseCase`
  - `GetDatasetDownstreamDependenciesUseCaseImpl`
  - `GetDatasetUpstreamDependenciesUseCaseImpl`

## [0.219.2] - 2025-01-24
### Added
- Reusable static database migrators 

## [0.219.1] - 2029-01-18
### Fixed
- Reverted unstable AWS API dependencies

## [0.219.0] - 2029-01-17
### Changed
- Massive crates restructuring around Open Data Fabric code:
  - `src/odf` concentrates large number of related crates now, preparing for future separation in different Git repo
  - old `opendatafabric` crate became `odf-metadata`
  - low-level repository implementations became `odf-storage[-...]` crates
  - specific storage technologies are gated via features (`lfs`, `s3`, `http`)
  - `DatasetFactory`, `Dataset`, `DatasetSummary`, `DatasetLayout`, `BlockRef`, 
      `MetadataChain` and visiting logic now are residents of `odf-dataset`
  - `kamu-data-utils` became `odf-data-utils`
  - multiple utility libraries introduced, shared both via ODF and main Kamu code 
    (`async-utils`, `file-utils`, `s3-utils`, `test-utils`)
  - `DatasetRepository` still stays in Kamu core, renamed to `DatasetStorageUnit` to better match it's current purpose
  - import statements pointing at ODF code have been cleaned all over the code base (use `odf` meta-crate only outside `src/odf`)


## [0.218.0] - 2029-01-17
### Changed
- Private Datasets:
  - OSO: using user actors / dateset resources that come from the database
    - Thus, any access check relies on real entities
  - GQL, added `Dataset.visibility()` to get the current visibility value
  - GQL, added `DatasetMut.setVisibility()` to be able to change the dataset visibility after it has been created
  - Deletion of previously created (and unused) ReBAC-properties and reindexing
  - OSO: updating the schema to use identifiers instead of names
  - OSO: added resource storage for access speed
  - E2E: Using the correct account in multi-tenant mode
    - And also the possibility of set it up
  - `DatasetOwnershipService`: moved to the `kamu-dataset` crate area & implemented via `DatasetEntryServiceImpl`
  - GQL, `DatasetMetadata.currentUpstreamDependencies`: indication if datasets not found/not accessed
  - GQL, `DatasetMetadata.currentDownstreamDependencies`: exclude datasets that cannot be accessed
  - E2E: added the ability to create an account using CLI

## [0.217.3] - 2025-01-14
### Fixed
- Fix crash on resolving dataset by non-existing account
- Minor improvements in event sourcing aggregation

## [0.217.2] - 2025-01-10
### Changed
- Updated to latest `datafusion` and `alloy` dependencies
- Performance improvements with batch loading of event sourcing aggregates

## [0.217.1] - 2025-01-09
### Changed
- Extended database config options with next fields: `maxConnections`, `maxLifeTimeSecs` and `acquireTimeoutSecs`

## [0.217.0] - 2025-01-08
### Changed
- GraphQL: flows are listed ordered by status and last event time
- Merged two methods(`saveEnvVariable` and `modifyEnvVariable`) from `DatasetEnvVarsMut` info one `upsertEnvVariable`
### Fixed
- GQL api flows queries now fetch dataset polling source only once per dataset(and only if Ingest flow type is here)
- Flow trigger status now become disable on flow fail

## [0.216.0] - 2024-12-30
### Changed
- Flight SQL protocol now supports anonymous and bearer token authentication
- The `kamu notebook` command now defaults to `DataFusion` engine for speed, but you can switch to Spark with `--engine spark` argument
- The `kamu notebook` command uses new image based on latest Jupyter and new [`kamu-client-python`](https://github.com/kamu-data/kamu-client-python) library
- The `kamu sql server` command now defaults to `DataFusion` engine with interface changed to use `--engine datafusion/spark`, removing the `--flight-sql` flag
- Examples in `examples/flightsql/python` were updated to new auth and showcasing `kamu` Python library
- Most notebooks in `examples/` directory are using `kamu` Python library with `DataFusion` engine, with Spark still in use for GIS extensions

## [0.215.1] - 2024-12-30
### Fixed
- GraphQL: in a multi-tenant workspace, `datasets.createEmpty` and `datasets.createFromSnapshot` mutations now return dataset aliases prefixed with account name.
- Fix DB transaction error in `/verify` REST endpoint (cherry-picked from `0.214.1`)

## [0.215.0] - 2024-12-27
### Added
- New entity `FlowTrigger` which is now responsible for flow activation and schedules
### Changed
- `DatasetFlowConfigsMut` now has only one method `setConfig` for all types of configurations

## [0.214.0] - 2024-12-23
### Added
- New `kamu system decode` command that can decode an arbitrary block file for debugging
- `export` command for bulk data exporting
### Changed
- `sql` command now allows to export query command results to file(s)
- FlightSQL session state management improvements

## [0.213.1] - 2024-12-18
### Fixed
- Removed all occurrences of `DataWriterMetadataState` from telemetry spans (too much pressure)

## [0.213.0] - 2024-12-18
### Added
- kamu-adapter-graphql: added macros (`from_catalog_n!()` & `unsafe_from_catalog_n!()`)
   that simplify the extraction of components from the DI catalog
- database-common: the logic for pagination of data processing is generalized in `EntityPageStreamer`
### Changed
- Speed up project build time by removing unused dependencies which were not detected by automated tools
- Extracted "planner" and "executor" for compacting, reset, set watermark, push ingest, partially polling ingest.
- Renamed long-running "executors" to "agents".
- Introduced `MetadataQueryService` to absorb simple queries that do not have to be defined at the level of metadata chian from the interface point of view.
### Fixed
- `DatasetEnvVar` entity now deletes during deleting `DatasetEntry` entity

## [0.212.0] - 2024-12-11
### Changed
- Upgraded to `datafusion v43`
### Fixed
- Ingest was sometimes producing Parquet files with non-sequential `offset` column which violated the ODF spec

## [0.211.0] - 2024-12-02
### Changed
- Dataset dependency graph is now backed with a database, removing need in dependency scanning at startup.

## [0.210.0] - 2024-11-28
### Added
- Console warning when deleting datasets which are out of sync with their push remotes
### Changed
- Separated Web UI runtime and UI configuration flags. UI configuration is now provided by API server too.
### Fixed
- Typo in feature flags (enableDatasetEnvVarsManagement)
                                                  ^

## [0.209.0] - 2024-11-25
### Changed
- Improved OpenAPI integration
- Replaced Swagger with Scalar for presenting OpenAPI spec
### Fixed
- `EXECUTE_TRANSFORM` flows now respect last success run time during config enabling and api-server restarting
- `kamu login`: add repo with `odf+` schema protocol

## [0.208.1] - 2024-11-22
### Fixed
- `kamu-base-with-data-mt` image building

## [0.208.0] - 2024-11-21
### Added
Introduced `DatasetRegistry` abstraction, encapsulating listing and resolution of datasets:
- Registry is backed by database-stored dataset entries, which are automatically maintained
- Scope for `DatasetRepository` is now limited to support `DatasetRegistry` and in-memory dataset dependency graph
- New concept of `ResolvedDataset`: a wrapper around `Arc<dyn Dataset>`, aware of dataset identity
- `DatasetRegistryRepoBridge` utility connects both abstractions in a simple way for testing needs
- Query and Dataset Search functions now consider only the datasets accessible for current user
- Core services now explicitly separate planning (transactional) and execution (non-transactional) processing phases
- Similar decomposition introduced in task system execution logic
- Revised implementation of core commands and services: `pull`, `push`, `reset`, `verify`, `compact`, setting watermark
- More parallelism from `pull` command, allowing to mix ingest/sync/transform operations of the same depth level
- Optimized `pull` flow, when a single non-recursive dataset is sent for processing
- Batched form for dataset authorization checks
- Ensuring correct transactionality for dataset lookup and authorization checks all over the code base
- Passing multi/single tenancy as an enum configuration instead of boolean
- Renamed outbox "durability" term to "delivery mechanism" to clarify the design intent
- Greatly reduced complexity and code duplication of many use case and service tests with `oop` macro for inheritance of harnesses

## [0.207.3] - 2024-11-21
### Changed
- Add version for `OutboxMessage` structure to prevent startup failures after breaking changes

## [0.207.2] - 2024-11-15
### Fixed
- E2E: revision of st/mt tests:
  - In cases where temporary workspaces are created,
     test variants for both single-tenant and multi-tenant have been added
  - New combinations activated
  - Certain duplicate tests have been removed
  - Some of the tests related to `kamu pull` only have been moved to the appropriate module
  - Activated missing tests for databases
- `kamu push`: crash in multi-tenant mode

## [0.207.1] - 2024-11-14
### Fixed
- `kamu pull`: crash in multi-tenant mode

## [0.207.0] - 2024-11-11
### Added
- E2E: reinforce test coverage
  - Covered all flow scenarios
  - Covered hot REST API endpoints
  - Reconfiguring test groups for a small speedup (10%)
  - Directory structure grooming
  - `KamuApiServerClientExt`: method grouping
- Dataset definition: added possibility to set defaults in templates:
  ```yaml
  fetch:
    kind: Container
    image: "ghcr.io/kamu-data/fetch-com.defillama:0.1.5"
    args:
      - --request-interval
      - '${{ env.request_interval || 2 }}'
  ```
### Changed
- HTTP API errors will now come in JSON format instead of plain text, for example:
  ```json
  { "message": "Incompatible client version" }
  ```
- GQL: The `DataQueryResultSuccess` type is extended to the optional `datasets` field,
   which contains information about the datasets participating in the query. Affected API:
  - `GQL DataQueries`: the field will be filled
  - `GQL DatasetData`: field will be empty because we already know which dataset is involved
### Fixed
- `kamu add` correctly handles snapshots with circular dependencies
- `kamu push` shows a human-readable error when trying to push to the non-existing repository
- Jupyter repository block documentation misleading

## [0.206.5] - 2024-10-29
### Changed
- Allow anonymous access to the content of recently uploaded files
- Updated to `arrow 53.2`, `datafusion 42.1`, `tower 0.6`, `opentelemetry 27` + minor updates

## [0.206.4] - 2024-10-28
### Fixed
- `kamu push` correctly handle `odf+` format repositories

## [0.206.3] - 2024-10-28
### Fixed
- Improved telemetry for dataset entry indexing process
- Corrected recent migration related to outbox consumptions of old dataset events

## [0.206.2] - 2024-10-26
### Changed
- GraphQL: Removed deprecated `JSON_LD` in favor of `ND_JSON` in `DataBatchFormat`
- GraphQL: In `DataBatchFormat` introduced `JSON_AOS` format to replace the now deprecated `JSON` in effort to harmonize format names with REST API
### Fixed
- GraphQL: Fixed invalid JSON encoding in `PARQUET_JSON` schema format when column names contain special characters (#746)

## [0.206.1] - 2024-10-24
### Changed
- `kamu repo list`: supports all types of output
- Tests: `sqlx + nextest` combination has been stabilized
- `DatasetEntryIndexer`: guarantee startup after `OutboxExecutor` for a more predictable initialization
  - Add `DatasetEntry`'is re-indexing migration
### Fixed
- `kamu push`: show correct error if server failed to store data

## [0.206.0] - 2024-10-22
### Added
- Introduced OpenAPI spec generation
  - `/openapi.json` endpoint now returns the generated spec
  - `/swagger` endpoint serves an embedded Swagger UI for viewing the spec directly in the running server
  - OpenAPI schema is available in the repo `resources/openapi.json` beside its multi-tenant version
- Added and expanded many E2E tests, improved test stability
- Added endpoint to read a recently uploaded file (`GET /platform/file/upload/{upload_token}`)
### Changed
- Removed support for deprecated V1 `/query` endpoint format
- The `/tail` endpoint was updated to better match V2 `/query` endpoint
### Fixed
- `kamu add`: fixed behavior when using `--stdin` and `--name` arguments

## [0.205.0] - 2024-10-15
### Changed
- `kamu push <dataset>` command now can be called without `--to` reference and Alias or Remote dataset repository will be used as destination
- `kamu login` command now will store repository to Repository registry. Name can be provided with `--repo-name` flag and to skip creating repo can be used `--skip-add-repo` flag

## [0.204.5] - 2024-10-08
### Added
- Postgres implementation for dataset entry and account Re-BAC repositories
### Changed
- `kamu repo alias list`: added JSON output alongside with other formats mentioned in the command's help
- Private Datasets, `DatasetEntry` integration that will allow us to build dataset indexing
  - Added `DatasetEntryService` for message processing
  - Added `DatasetEntryIndexer` for one-shot indexing
  - Extend `DatasetLifecycleMessageCreated` with `dataset_name` field
  - Introducing `DatasetLifecycleMessageRenamed`
- Simplified error handling code in repositories
- Hidden part of the test code behind the feature gate
- Updated our crate dependencies so they can be built in isolation
### Fixed
- `--yes / -y` flag: fixed when working from a TTY
- CI: Fixes `kamu-base-with-data-mt` image builds

## [0.204.4] - 2024-09-30
### Changed
- CLI command tweaks:
  - Make `--yes / -y` flag global
  - Add confirmation step to `system compact` command
  - Add support for patterns to `system compact` to process multiple datasets at once
  - Fixed argument parsing error in `kamu system compact` command
- Simplified organization of startup initialization code over different components
### Fixed
- Broken catalog issue for server and transactional modes
  - Added several E2E tests (happy paths) covering the Flows tab in the UI
- Corrected behavior of `MySqlAccountRepository::get_accounts_by_ids()`, for the case of empty IDs collection

## [0.204.3] - 2024-09-26
### Fixed
- Dataset creation with unique alias but with existing id for FS dataset storage mode
- `kamu init`: fixed regression in case of using `exists_ok` flag... finally

## [0.204.2] - 2024-09-26
### Fixed
- `kamu init`: fixed regression in case of using `exists_ok` flag

## [0.204.1] - 2024-09-25
### Fixed
- Fixed build regression, in case `web-ui` feature flag is used

## [0.204.0] - 2024-09-25
### Changed
- If not explicitly configured, a SQLite database is used for a multi-tenant workspace
- If a SQLite database is used, built-in migrations are automatically applied
- Start processing added Outbox messages after successful command execution
- DI: `ServerCatalog` added, to split dependencies

## [0.203.1] - 2024-09-24
### Added
- Added database migration & scripting to create an application user with restricted permissions
- `kamu delete` command will respect dependency graph ordering allowing to delete multiple datasets without encountering dangling reference

## [0.203.0] - 2024-09-22
### Added
- Support `List` and `Struct` arrow types in `json` and `json-aoa` encodings

## [0.202.1] - 2024-09-20
### Fixed
- Open Telemetry integration fixes

## [0.202.0] - 2024-09-20
### Changed
- Major dependency upgrades:
  - DataFusion 42
  - HTTP stack v.1
  - Axum 0.7
  - latest AWS SDK
  - latest versions of all remaining libs we depend on
- Outbox refactoring towards true parallelism via Tokio spaned tasks instead of futures
### Fixed
- Failed flows should still propagate `finishedAt` time
- Eliminate `span.enter`, replaced with instrument everywhere

## [0.201.0] - 2024-09-18
### Added
- REST API: New `/verify` endpoint allows verification of query commitment as per [documentation](https://docs.kamu.dev/node/commitments/#dispute-resolution) (#831)
### Changed
- Outbox main loop was revised to minimize the number of transactions:
    - split outbox into planner and consumption jobs components
    - planner analyzes current state and loads a bunch of unprocessed messages within a 1 transaction only
    - consumption jobs invoke consumers and detect their failures
- Detecting concurrent modifications in flow and task event stores
- Improved and cleaned handling of flow abortions at different stages of processing
- Revised implementation of flow scheduling to avoid in-memory time wheel:
    - recording `FlowEventScheduledForActivation` event (previously, placement moment into the time wheel)
    - replaced binary heap based time wheel operations with event store queries
    - Postgres/SQLite event stores additionally track activation time for the waiting flows
    - in-memory event store keeps prepared map-based lookup structures for activation time

## [0.200.0] - 2024-09-13
### Added
- Added first integration of Prometheus metrics starting with Outbox
- Added `--metrics` CLI flag that will dump metrics into a file after command execution
### Changed
- Telemetry improvements:
   - Improved data collected around transactional code
   - Revised associating span objects with large JSON structures such as messages
   - Suppressed several noisy, but not very useful events
- Improved Outbox stability when message consumers fail
- Similarly, Task Executor keeps executing next tasks in case running a task results in an internal error

## [0.199.3] - 2024-09-11
### Fixed
- Associating correct input dataset that was hard compacted with the error during transformation of derived dataset

## [0.199.2] - 2024-09-09
### Added
- REST API: The `/query` endpoint now supports response proofs via reproducibility and signing (#816)
- REST API: New `/{dataset}/metadata` endpoint for retrieving schema, description, attachments etc. (#816)
### Fixed
- Fixed unguaranteed ordering of events when restoring event sourcing aggregates
- Enqueuing and cancelling future flows should be done with transactions taken into account (via Outbox)

## [0.199.1] - 2024-09-06
### Fixed
- Fixed crash when a derived dataset is manually forced to update while an existing flow
  for this dataset is already waiting for a batching condition

## [0.199.0] - 2024-09-06
### Added
- Persistency has been enabled for Task and Flow domains.
  Both `TaskExecutor` and `FlowExecutor` now fully support transactional processing mode,
  and save state in Postgres or Sqlite database.
- Tasks now support attaching metadata properties. Storing task->flow association as this type of metadata.
- Flows and Tasks now properly recover the unfinished requests after server restart
### Changed
- Simplified database schema for flow configurations and minimized number of migrations
   (breaking change of the database schema)
- Introduced `pre_run()` phase in flow executor, task executor & outbox processor to avoid startup races
- Explicit in-memory task queue has been eliminated and replaced with event store queries
- Get Data Panel: use SmTP for pull & push links
- GQL api method `setConfigCompaction` allows to set `metadataOnly` configuration for both root and derived datasets
- GQL api `triggerFlow` allows to trigger `HARD_COMPACTION` flow in `metadataOnly` mode for both root and derived datasets

## [0.198.2] - 2024-08-30
### Added
- Container sources allow string interpolation in env vars and command
- Private Datasets, changes related to Smart Transfer Protocol:
  - `kamu push`: added `--visibility private|public` argument to specify the created dataset visibility
  - Send the visibility attribute in the initial request of the push flow
### Changed
- Schema propagation improvements:
  - Dataset schema will be defined upon first ingest, even if no records were returned by the source
  - Schema will also be defined for derivative datasets even if no records produced by the transformation
  - Above ensures that datasets that for a long time don't produce any data will not block data pipelines
- Smart Transfer Protocol:
  - Use `CreateDatasetUseCase` in case of creation at the time of the dataset pulling
  - Now requires the `x-odf-smtp-version` header, which is used to compare client and server versions to prevent issues with outdated clients

## [0.198.1] - 2024-08-28
### Added
- Private Datasets, ReBAC integration:
  - ReBAC properties update based on `DatasetLifecycleMessage`'s:
  - `kamu add`: added hidden `--visibility private|public` argument, assumed to be used in multi-tenant case
  - GQL: `DatasetsMut`:
    - `createEmpty()`: added optional `datasetVisibility` argument
    - `createFromSnapshot()`: added optional `datasetVisibility` argument

## [0.198.0] - 2024-08-27
### Changed
- If a polling/push source does not declare a `read` schema or a `preprocess` step (which is the case when ingesting data from a file upload) we apply the following new inference rules:
  - If `event_time` column is present - we will try to coerce it into a timestamp:
    - strings will be parsed as RFC3339 date-times
    - integers will be treated as UNIX timestamps in seconds
  - Columns with names that conflict with system columns will get renamed
- All tests related to databases use the `database_transactional_test` macro
- Some skipped tests will now also be run
- Access token with duplicate names can be created if such name exists but was revoked (now for MySQL as well)
- Updated `sqlx` crate to address [RUSTSEC-2024-0363](https://rustsec.org/advisories/RUSTSEC-2024-0363)
### Fixed
- Derivative transform crash when input datasets have `AddData` events but don't have any Parquet files yet

## [0.197.0] - 2024-08-22
### Changed
- **Breaking:** Using DataFusion's [`enable_ident_normalization = false`](https://datafusion.apache.org/user-guide/configs.html) setting to work with upper case identifiers without needing to put quotes everywhere. This may impact your root and derivative datasets.
- Datafusion transform engine was updated to latest version and includes JSON extensions
- **Breaking:** Push ingest from `csv` format will default to `header: true` in case schema was not explicitly provided
- Access token with duplicate names can be created if such name exists but was revoked
- Many examples were simplified due to ident normalization changes
### Fixed
- Crash in `kamu login` command on 5XX server responses
- The push smart protocol now delivers internal errors to the client
### Added
- HTTP sources now include `User-Agent` header that defaults to `kamu-cli/{major}.{minor}.{patch}`
- Externalized configuration of HTTP source parameters like timeouts and redirects
- CI: build `sqlx-cli` image if it is missing

## [0.196.0] - 2024-08-19
### Added
- The `/ingest` endpoint will try to infer the media type of file by extension if not specified explicitly during upload.
   This resolves the problem with `415 Unsupported Media Type` errors when uploading `.ndjson` files from the Web UI.
- Private Datasets, preparation work:
  - Added SQLite-specific implementation of ReBAC repository
  - Added SQLite-specific implementation of `DatasetEntryRepository`
- `internal-error` crate:
  - Added `InternalError::reason()` to get the cause of an error
  - Added methods to `ResultIntoInternal`:
    - `map_int_err()` - shortcut for `result.int_err().map_err(...)` combination
    - `context_int_err()` - ability to add a context message to an error
- Added macro `database_transactional_test!()` to minimize boilerplate code
### Changed
- Upgraded `sqlx` crate to v0.8
- Renamed `setConfigSchedule` GQL api to `setConfigIngest`. Also extended
  `setConfigIngest` with new field `fetchUncacheable` which indicates to ignore cache
  during ingest step

## [0.195.1] - 2024-08-16
### Fixed
- Add `reset` ENUM variant to `dataset_flow_type` in postgres migration

## [0.195.0] - 2024-08-16
### Added
- Reliable transaction-based internal cross-domain message passing component (`MessageOutbox`), replacing `EventBus`
  - Metadata-driven producer/consumer annotations
  - Immediate and transaction-backed message delivery
  - Background transactional message processor, respecting client idempotence
- Persistent storage for flow configuration events
### Changed
- Upgraded to `datafusion v41` (#713)
- Introduced use case layer, encapsulating authorization checks and action validations, for first 6 basic dataset scenarios
   (creating, creating from snapshot, deleting, renaming, committing an event, syncing a batch of events),
- Separated `DatasetRepository` on read-only and read-write parts
- Isolated `time-source` library
### Fixed
- E2E: added additional force off colors to exclude sometimes occurring ANSI color sequences
- E2E: modify a workaround for MySQL tests

## [0.194.1] - 2024-08-14
### Fixed
- Add `recursive` field to `Reset` flow configurations in GQL Api which triggers `HardCompaction` in `KeepMetadataOnly` mode flow for each owned downstream dependency

## [0.194.0] - 2024-08-13
### Changed
- Change `mode` argument for `DatasetEnvVarsConfig` to `enabled: Option<bool>`
### Added
- New `Reset` flow in GQL Api which can be triggered manually for `Root` and `Derivative` datasets
- Private Datasets, preparation work:
  - Added in-mem implementation of ReBAC repository
  - Added in-mem implementation of `DatasetEntryRepository`

## [0.193.1] - 2024-08-09
### Fixed
- Panic for `EXECUTE_TRANSFORM` flow without dataset env vars enabled feature

## [0.193.0] - 2024-08-07
### Added
- `kamu add` command accepts optional `--name` argument to add a snapshot under a different name

## [0.192.0] - 2024-08-07
### Added
- `kamu --no-color` to disable color output in the terminal.
### Changed
- New recursive flag for `CompactionConditionFull` input to trigger
  Hard compaction with keep metadata only mode for each derived dataset
- E2E: Reorganized work with tests that call `kamu-cli`:
  - Added `kamu-cli-puppet` crate to allow `kamu-cli` to be run as a separate process from tests
  - Removed past `kamu-cli` wrapper that ran in-process.
  - Some of `kamu-cli` tests that are inherently E2E are moved and adapted to E2E scope (in-mem area)
  - For convenience, the test run macros are now procedural
  - Various Windows-related tweaks & fixes
### Fixed
- Return `RootDatasetCompacted` error for manual triggered `EXECUTE_TRANSFROM` flows
- Using new Spark image that fixes serialization errors when working with large GIS datasets
- Fixed container runtime for systems using SELinux

## [0.191.5] - 2024-07-30
### Fixed
- Ingest flow panic with database api mode

## [0.191.4] - 2024-07-22
### Fixed
- Parsing passwords includes specific symbols in database common crate

## [0.191.3] - 2024-07-22
### Fixed
- Script for api server database migration issue with passwords includes
  specific symbols

## [0.191.2] - 2024-07-18
### Fixed
- Panic for `DatasetEnvVars` API with wrong configuration
- Moved `DATASET_ENV_VAR_ENCRYPTION_KEY`from env to config

## [0.191.1] - 2024-07-16
### Fixed
- `opendatafabric` crate was not compiling without `sqlx` feature

## [0.191.0] - 2024-07-16
### Fixed
- Obscure error during push duplicate dataset with different aliases
- Get Data Panel: fixed `base_url_rest` calculation  in case the API server is started on a random port
- Minor corrections to references in generated code documentation
### Changed
- Upgraded `rustc` version and some dependencies
- E2E: unblocked parallel run for tests

## [0.190.1] - 2024-07-10
### Fixed
- `DatasetEnvVars` inmem deleting

## [0.190.0] - 2024-07-09
### Added
- New repository `DatasetEnvVars` to work with dataset secrets
- Now is possible to set new `DatasetEnvVars` configuration to `storage`
  and manage it via GQL api
- New Gql APIs to manage dataset env vars
  - `listEnvVariables` to fetch list of env vars by dataset
  - `exposedValue` to get secret value of env var by id
  - `saveEnvVariable` to store new dataset env var
  - `deleteEnvVariable` to delete dataset env var
  - `modifyEnvVariable` to modify dataset env var

## [0.189.7] - 2024-07-04
### Added
- Added Kamu access token E2E test
- SmTP: added E2E test group to cover the pushing and pulling of datasets
### Changed
- Wrapping only necessary, not all HTTP requests in a transaction
- Respect the `--quiet` option for:
  - `kamu add`
  - `kamu ingest`
  - `kamu push`
### Fixed
- Fixed SmTP working together with transactions

## [0.189.6] - 2024-07-03
### Fixed
- GQL API regression where unparsable SQL was ending up in internal error
- REST API `/query` endpoint will return `400 Bad Request` in case of unparsable SQL
- Bug fixed in database IAM token authentication method (redundant session token request)

## [0.189.4] - 2024-07-02
### Fixed
- GQL access token list pagination

## [0.189.3] - 2024-07-02
### Fixed
- SQLX images now include scripts and programs necessary to fetch database credentials from AWS secrets manager

## [0.189.2] - 2024-07-01
### Fixed
- AWS secret stores both user name and password, so database username should be a secret too.

## [0.189.1] - 2024-06-28
### Fixed
- Modify revoke access token GQL response according to design

## [0.189.0] - 2024-06-28
### Added
- Support multiple methods to access database:
  - via raw password
  - via password stored as AWS secret
  - via generated AWS IAM authentication tokens
- Support periodic database password rotation with configurable period

## [0.188.6] - 2024-06-27
### Fixed
- Added missed field to create access token result API

## [0.188.5] - 2024-06-26
### Added
- `kamu system api-server`: Added the option of overriding the base URL in the API with `--external-address`.
  Can be handy when launching inside a container

## [0.188.4] - 2024-06-25
### Changed
- Renamed all places compacting -> compacting

## [0.188.3] - 2024-06-24
### Fixed
- Fixed support of  ingestion via file upload in `kamu ui` mode
  and `kamu system api-server` mode with custom HTTP port
- Fixed launching `kamu ui` mode (related to transactions management)

## [0.188.2] - 2024-06-20
### Added
- Added an E2E test group for REST API
### Changed
- MySQL E2E tests are turned off
- The `<owner/dataset>/tail` REST API endpoint will:
  - return `404 Not Found` on not found datasets
  - return `202 No Content` on empty datasets
### Fixed
- Stabilized query handling in case of database usage; affected:
  - The `<owner/dataset>/tail` REST API
  - The `/query` REST API
  - `kamu system tail` command
  - `kamu sql` command
- Fixed memory leak when working with DataFusion

## [0.188.1] - 2024-06-17
### Changed
- The `/query` REST API endpoint will:
  - return `404 Not Found` on not found datasets
  - return `400 Bad Request` on invalid SQL
  - return `422 Unprocessable Content` on unrecognized request body fields

## [0.188.0] - 2024-06-14
### Added
- New repository `AccessTokenRepository` to work with new access tokens
- Middleware now accept new token format `Bearer ka_*`
- New Gql APIs to manage new access tokens
  - `listAccessTokens` to fetch access tokens by account
  - `createAccessToken` to create new access token for account
  - `revokeAccessToken` to revoke existing access token

## [0.187.0] - 2024-06-14
### Added
- The `/query` REST API endpoint now supports:
  - POST requests with all parameters being passed via body
  - Specifying schema format
  - Specifying `aliases` to associate table names with specific dataset IDs
  - Returning and providing state information to achieve full reproducibility of queries

## [0.186.0] - 2024-06-13
### Added
- New `EthereumLogs` polling source allows to stream and decode log data directly from any ETH-compatible blockchain node
  - See the updated `examples/reth-vs-snp500` example
  - See the new [`datafusion-ethers`](https://github.com/kamu-data/datafusion-ethers) crate for implementation details
- Added E2E test infrastructure
  - Added necessary components for managed run -- for startup, operations, and shutdown
### Changed
- Upgraded to `arrow 52` and `datafusion 39`
- Improved binary data formatting in CLI table output - instead of the `<binary>` placeholder it will display an abbreviated hex values e.g. `c47cf6…7e3755`
- JSON and CSV formatters can now output binary data - it will be `hex`-encoded by default
- Hidden arguments and options are excluded from [the CLI reference](resources/cli-reference.md)
### Fixed
- JSON formatter now properly supports `Decimal` types
- Stabilized startup using connection to databases
  - Added HTTP middleware that wraps each request into a separate transaction
  - Also added wrapping for some commands, in particular `kamu system generate-token`
  - The structure of services that required lazy access to databases was reorganized:
     - Extracted `PredefinedAccountsRegistrator` & `DatasetOwnershipServiceInMemoryStateInitializer`
- Fixed potential crash when attempting to rollback a transaction if the connection fails to establish

## [0.185.1] - 2024-06-07
### Fixed
- Fixed support of `--force` mode for pull/push actions using Smart Transfer Protocol

## [0.185.0] - 2024-06-06
### Added
- New `--reset-derivatives-on-diverged-input` flag to `kamu pull` command, which will trigger
  compaction for derived dataset if transformation fails due to root dataset compaction and retry transformation
- Initial support for ingestion via file uploads, with local FS and S3-based storage for temporary files
### Changed
- `AddPushSource` event may omit specifying a schema. In this case, the very first push ingestion invocation
  would try to make a best-effort auto-inference of the data schema.
### Fixed
- Fixed issue with smart protocol transfer operations upon empty datasets

## [0.184.0] - 2024-05-28
### Changed
- `InitiatorFilterInput` now accept `[AccountID]` instead of `AccountName`
  `AccountFlowFilters` now filter by `DatasetId` instead of `DatasetName`.
- Upgraded to `datafusion v38`
### Added
- Added a public image with [sqlx-cli](/images/sqlx-cli)
- Added a [configuration](/images/persistent-storage) of running a `kamu` API server along with a database,
  for persistent storage of data
- New `listFlowInitiators` api to fetch all initiators of flows
- New `allPaused` method in `AccountFlowConfigs` API

## [0.183.0] - 2024-05-22
### Added
- New `keep_metadata_only` flag to `HardCompaction` flow. Also extended `FlowState` with `ConfigSnapshot`
  and possibility to pass configuration during triggering a flow
### Fixed
- Added support of `--all` flag to the `kamu delete` command
- Made recursive deletion dataset with provided `%` pattern
### Changed
- `HardCompaction` configuration now is one of `Full` or `KeepMetadataOnly` variants. In case of
  `KeepMetadataOnly` variant required to provide `recursive` value which will trigger downstream
  dependencies compaction

## [0.182.0] - 2024-05-20
### Added
- Loading database components relying on CLI config
### Fixed
- Panic when creating a workspace with an existing config

## [0.181.2] - 2024-05-20
### Fixed
- `kamu login --check` supports searching both by frontend and backend URL

## [0.181.1] - 2024-05-20
### Fixed
- Panic when resolving datasets in GraphQL API for unregistered accounts

## [0.181.0] - 2024-05-14
### Added
- Introduced MQTT protocol support (see [FetchStepMqtt](https://docs.kamu.dev/odf/reference/#fetchstepmqtt) and the new [`mqtt` example](/examples/mqtt))
- The `kamu system compact` command now accepts the `--keep-metadata-only` flag, which performs hard
  compaction of dataset(root or derived) without retaining `AddData` or `ExecuteTransform` blocks
### Fixed
- Panic while performing data ingesting in the derived datasets

## [0.180.0] - 2024-05-08
### Added
- GraphQL account flows endpoints:
  - List of flows by account(including filters `byDatasetName`, `byFlowType`, `byStatus`, `byInitiator`)
  - Pause all flows by account
  - Resume all flows by account
### Changed
- Correct JWT config creation for `kamu-node`
### Fixed
- `kamu repo alias rm` command regression crash. Changed accepted type and covered by integration test

## [0.179.1] - 2024-05-07
### Changed
- Adding derived traits needed for `kamu-node`

## [0.179.0] - 2024-05-06
### Changed
- Refactoring of authorization configuration data: separation into configuration models and logic for loading them from environment variables

## [0.178.0] - 2024-05-04
### Added
- Flow system: implemented persistent repositories (PostgreSQL, SQLite) for flow configuration events
- Support for persistent accounts:
  - supports Postgres, MySQL/MariaDB, SQLite database targets
  - accounts have a fully functional DID-identifier:
    - based on account name for CLI mode
    - auto-registered randomly on first GitHub login
  - account ID resolutions are no longer mocked
- REST API to login remotely using password and GitHub methods
### Fixed
- Compaction datasets stored in an S3 bucket

## [0.177.0] - 2024-04-25
### Added
- REST data APIs and CLI commands now support different variations of JSON representation, including:
  - `Array-of-Structures` e.g. `[{"c1": 1, "c2": 2}, {"c1": 3, "c2": 4}]` (default)
  - `Structure-of-Arrays` e.g. `{"c1": [1, 3], "c2": [2, 4]}`
  - `Array-of-Arrays` e.g. `[[1, 2], [3, 4]]`
- REST data APIs now also return schema of the result (pass `?schema=false` to switch it off)
### Changed
- Upgraded to `datafusion` `v37.1.0`
- Split the Flow system crates
### Fixed
- `kamu system diagnose` command crashes when executed outside the workspace directory

## [0.176.3] - 2024-04-18
### Changed
- Updated KAMU_WEB_UI image to latest release 0.18.1

## [0.176.2] - 2024-04-16
### Fixed
- Fix the instant run of `ExecuteTransform` flow after the successful finish of `HardCompaction` flow
- Extend `FlowFailed` error type to indicate when `ExecuteTransform` failed due to `HardCompaction` of root dataset

## [0.176.1] - 2024-04-16
### Fixed
- Split result for different(`setFlowConfigResult`, `setFlowBatchingConfigResult`, `setFlowCompactionConfigResult`) flow configuration mutations

## [0.176.0] - 2024-04-15
- New engine based on RisingWave streaming database ([repo](https://github.com/kamu-data/kamu-engine-risingwave)) that provides mature streaming alternative to Flink. See:
  - Updated [supported engines](https://docs.kamu.dev/cli/supported-engines/) documentation
  - New [top-n](https://docs.kamu.dev/cli/get-started/examples/leaderboard/) dataset example highlighting retractions
  - Updated `examples/covid` dataset where RisingWave replaced Flink in tumbling window aggregation

## [0.175.0] - 2024-04-15
### Added
- The `kamu ingest` command can now accept `--event-time` hint which is useful for snapshot-style data that doesn't have an event time column
- The `/ingest` REST API endpoint also supports event time hints via `odf-event-time` header
- New `--system-time` root parameter allows overriding time for all CLI commands
### Fixed
- CLI shows errors not only under TTY
- Removed `paused` from `setConfigCompaction` mutation
- Extended GraphQL `FlowDescriptionDatasetHardCompaction` empty result with a resulting message
- GraphQL Dataset Endpoints object: fixed the query endpoint

## [0.174.1] - 2024-04-12
### Fixed
- Set correct ODF push/pull websocket protocol

## [0.174.0] - 2024-04-12
### Added
- `HardCompaction` to flow system

## [0.173.0] - 2024-04-09
### Added
- OData API now supports querying by collection ID/key (e.g. `account/covid.cases(123)`)
### Fixed
- Handle broken pipe panic when process piping data into `kamu` exits with an error
- GraphQL Dataset Endpoints object: tenant-insensitive paths & updated REST API push endpoint

## [0.172.1] - 2024-04-08
### Fixed
- Add precondition flow checks
- Fix URLs for Get Data panel

## [0.172.0] - 2024-04-08
### Added
- Added persistence infrastructure prototype based on `sqlx` engine:
   - supports Postgres, MySQL/MariaDB, SQLite database targets
   - sketched simplistic Accounts domain (not-integrated yet)
   - converted Task System domain to use persistent repositories
   - added test infrastructure for database-specific features
   - automated and documented development flow procedures in database offline/online modes

## [0.171.0] - 2024-04-05
### Added
- Support `ArrowJson` schema output format in QGL API and CLI commands
- New `kamu system compact <dataset>` command that compacts dataslices for the given dataset
### Changed
- Case-insensitive comparisons of `dataset`s, `account`s and `repo`s

## [0.170.0] - 2024-03-29
### Added
- Added GraphQL Dataset Endpoints object
### Changed
- REST API: `/ingest` endpoint will return HTTP 400 error when data cannot be read correctly
- Improved API token generation command

## [0.169.0] - 2024-03-25
### Changed
- Updated embedded Web UI to `v0.17.0`
### Fixed
- S3 Repo: Ignore dataset entries without a valid alias and leave them to be cleaned up by GC
- Caching object repo: Ensure directory exists before writing objects

## [0.168.0] - 2024-03-23
### Changed
- FlightSQL: For expensive queries `GetFlightInfo` we will only prepare schemas and not compute results - this avoids doing double the work just to return `total_records` and `total_bytes` in `FlightInfo` before result is fetched via `DoGet`
- Optimized implementation of Datafusion catalog, scheme, and table providers that includes caching and maximally delays the metadata scanning

## [0.167.2] - 2024-03-23
### Fixed
- FlightSQL: Improved Python connectivity examples (ADBC, Sqlalchemy, DBAPI2, JDBC)
- FlightSQL: Fix invalid `location` info in `FlightInfo` that was causing errors in some client libraries

## [0.167.1] - 2024-03-20
### Fixed
- Bug when handle created during dataset creation had empty account name in a multi-tenant repo.

## [0.167.0] - 2024-03-19
### Added
- Implementation of `ObjectRepository` that can cache small objects on local file system (e.g. to avoid too many calls to S3 repo)
- Optional `S3RegistryCache` component that can cache the list of datasets under an S3 repo to avoid very expensive bucket prefix listing calls

## [0.166.1] - 2024-03-14
### Fixed
- Allow OData adapter to skip fields with unsupported data types instead of chasing

## [0.166.0] - 2024-03-14
### Added
- Experimental support for [OData](https://www.odata.org/) protocol
### Fixed
- Pulling datasets by account in multi-tenant workspace

## [0.165.0] - 2024-03-12
### Updated
- Extended flow history:
   - start condition update event now holds a snapshot of the start condition
   - input dataset trigger now returns a queryable Dataset object instead of simply identifier
   - dependent dataset flows should not be launched after Up-To-Date input flow
### Fixed
- Zero value handling for `per_page` value in GraphQL
- Flow history: more corrections to show natural time of flow events and keep flow system testable
- Fixed metadata chain scanning regression

## [0.164.2] - 2024-03-07
### Changed
- Using `cargo udeps` to detect unused dependencies during linting
### Fixed
- Flow history no longer produces duplicate flow abortion events
- Flow history no longer shows initiation time that is earlier than the next event's time

## [0.164.1] - 2024-03-06
### Changed:
- Flow status `Cancelled` was finally replaced with `Aborted`, unifying cancellation types for simplicity
### Fixed
- Flow system now pauses flow configuration, even when cancelling an already completed flow

## [0.164.0] - 2024-03-06
### Added
- Added support of wildcard patterns for `kamu pull` and `kamu push` commands
- Added `{dataset}/tail` and `/query` REST API endpoints
### Changed
- Optimization of passes through metadata chain with API using Visitors

## [0.163.1] - 2024-03-01
### Fixed
- Fixed `mapboxgl` dependency issue in Jupyter image

## [0.163.0] - 2024-03-01
### Changed
- Simplified flow statuses within Flow System (no more Queued or Scheduled status)
- Extended flow start conditions with more debug information for UI needs
- Simplified flow cancellation API:
    - Cancelling in Waiting/Running states is accepted, and aborts the flow, and it's associated tasks
    - Cancelling in Waiting/Running states also automatically pauses flow configuration

## [0.162.1] - 2024-02-28
### Added
- `kamu system check-token` command for token debugging
### Fixed
- `kamu system api-server` startup failure

## [0.162.0] - 2024-02-28
### Added
- Flow system now fully supports batching conditions for derived datasets:
   - not launching excessive flows unless minimal number of input records is accumulated
   - not waiting on the batching condition over a limit of 24h, if at least something accumulated
### Fixed
- `kamu login` no longer requires workspace in `--user` scope (#525)
- Sync will correctly select smart ODF protocol when pushing/pulling via repository alias (#521)
- Fixed `kamu verify` crash under verbose logging (#524)
- Increased default number of results returned by `kamu search` command

## [0.161.0] - 2024-02-26
### Added
- `kamu search` command now works with ODF repositories

## [0.160.0] - 2024-02-26
### Changed
- Upgraded to latest `datafusion` `v36.0.0`
- Upgraded to latest `jupyter`
### Added
- New `kamu system generate-token` command useful for debugging node interactions
- New `--check` flag for `kamu login` command to validate token with the remote and exit

## [0.159.0] - 2024-02-16
### Added
- New `--exists-ok` flag for `kamu init` command
### Fixed
- Ignoring the trailing slash during inference of a dataset name from pull URL

## [0.158.0] - 2024-02-13
### Added
- Flows API now reports number of ingested/transformed blocks & records to improve UI informativity
- Support of `--recursive` flag for `kamu delete` and `kamu verify` commands
### Changed
- The state when all flows of the given dataset are paused should be queryable via GraphQL API
- Added caching of metadata chains to improve performance within transactions

## [0.157.0] - 2024-02-12
### Added
- Complete support for `arm64` architecture (including M-series Apple Silicon)
  - `kamu-cli` now depends on multi-platform Datafusion, Spark, Flink, and Jupyter images allowing you to run data processing at native CPU speeds
### Changed
- Spark engine is upgraded to latest version of Spark 3.5
- Spark engine is using [ANSI mode](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html) by default which produces helpful errors instead of silently returning `null` in many built-in functions
### Fixed
- Modeling mistake in Smart Transfer Protocol that creates unexpected push/pull transfer path for metadata blocks

## [0.156.3] - 2024-02-09
### Added
- Native support for `arm64` architecture (including M-series Apple Silicon) in `kamu-cli` and `kamu-engine-datafusion`
  - Note: Flink and Spark engine images still don't provide `arm64` architecture and continue to require QEMU
### Changed
- Flow system scheduling rules improved to respect system-wide throttling setting and take last successful run into account when rescheduling a flow or after a restart

## [0.156.2] - 2024-02-07
### Changed
- Using unique container and network names to prevent collisions when running concurrent `kamu` processes
- Improved error handling for all subprocesses

## [0.156.1] - 2024-02-05
### Fixed
- Pausing dataset flow configuration via the dedicated API should have impact on the currently running flow

## [0.156.0] - 2024-02-03
### Added
- New type `DatasetRefPattern` which allows CLI command to accept global pattern
- New GraphQL APIs for quick pausing/resuming of dataset flow configs preserving the scheduling rules
- New GraphQL APIs for server-side filtering of flow listings (by type, by status, and by initiator)
### Changed
- `kamu deleted` and `kamu verify` now accepts global pattern expression
- Error handling for pipe subprocesses with file output
- Pagination implementation made more efficient for flows and tasks event stores

## [0.155.0] - 2024-01-25
### Added
- Datafusion-based interactive SQL shell
### Changed
- Datafusion is now the default engine for `kamu sql` command

## [0.154.2] - 2024-01-25
### Changed
- Use artificial control over time in `FlowService` tests to stabilize their behavior
- CRON expressions API should allow only classic 5-component syntax

## [0.154.1] - 2024-01-24
### Fixed
- Eliminated issue when launching transform flows for derived datasets after upstream dataset is updated.

## [0.154.0] - 2024-01-24
### Added
- `kamu logout` command accepts `--all` switch to drop all current server sessions
### Changed
- `kamu login` and `kamu logout` commands accept server URL as a positional argument, not as `-s` switch
- Improved output reporting of `kamu logout` command
### Fixed
- `kamu login` and `kamu logout` commands properly handle platform URLs without an explicit schema (`https://` attached by default)
- Flow configuration API no longer crashes on specific input combinations when interval expressed in smaller time units
   exceed minimal boundary that forms a bigger time unit
- Fixed runtime crashes related to background execution of automatically scheduled tasks

## [0.153.0] - 2024-01-17 (**BREAKING**)
### Changed
- This release contains major breaking changes and will require you to re-create your workspace (sorry!)
- Changes primarily reflect the **major updates in ODF spec**:
  - schema harmonization and scanning performance (see https://github.com/open-data-fabric/open-data-fabric/pull/71)
  - and unified changelog schema to support **retractions and corrections** (see https://github.com/open-data-fabric/open-data-fabric/pull/72)
- Metadata
  - DIDs and hashes now use `base16` encoding (see [RFC-012](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/012-recommend-base16-encoding.md))
  - Enum representation in YAML manifests now favors `PascalCase` (see [RFC-013](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/013-yaml-enum-representation.md))
  - When defining transformation queries in `SetPollingSource`, `AddPushSource`, and `SetTransform` events, the output query is now considered to be the one without an alias
  - the `inputs` in `SetTransform` now use only two fields `datasetRef` (for reference or ID of a dataset) and `alias` for referring to the input in SQL queries
  - `Csv` reader format has been reduced to essential properties only
- Data
  - You will notice a new `op` column in all dataset which is used to signify **retractions and corrections** (see [RFC-015](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/015-unified-changelog-stream-schema.md))
  - `Snapshot` merge strategy will no longer produce `obsv` column but instead use the new unified retraction/correction mechanism via `op` column
- `tail` command now sorts events by `offset` in descending order
- `multiformats` were extracted into a separate crate
### Removed
- Pure Spark ingest has been removed
  - Datafusion ingest is now default option for polling and push sources
  - Spark and other engines can still be used for `preprocess` step to perform transformations which Datafusion does not yet support (e.g. GIS projection conversion)
- Dropped support for deprecated `JsonLines` format
### Added
- Engine protocol was extended with `execute_raw_query` operation
- Metadata chain added a lot more strict validation rules
- `setWatermark` mutation in GQL API

## [0.152.0] - 2024-01-17
### Added
- Initial support for local predefined Admin users
- New GraphQL APIs extending flows system capabilities:
   - ability to list summary information about flows
   - flow execution history function
- New command `kamu system diagnose` to run checks for correct system work
- Additional info about workspace and container version for `kamu system info` command
### Fixed
- Fixed bug in getting available dataset actions for a user, in case of `kamu ui`
- `kamu add`: corrected a link in help examples

## [0.151.0] - 2024-01-09
### Added
- New GraphQL APIs to manually schedule and cancel dataset flows
- Cron expression implementation for dataset flows
### Changed
- Automatically cancelling scheduled tasks if parent flow is cancelled or aborted
### Fixed
- Fixed initialization of datasets without dependencies causing UI breakage

## [0.150.1] - 2023-12-29
### Added
- New flag `--get-token` for `kamu system api-server` cli command which additionally prints
  JWT token in console
### Fixed
- Fixed async file flushing issues that could result in a race condition when using containerized ingest
- `kamu pull`: fixed containerized iterative ingestion

## [0.150.0] - 2023-12-27
### Added
- GraphQL API to configure automatic run of dataset flows:
  - a schedule for main flows, like ingest of root datasets
  - a batching condition for dependent flows, such as executing transforms
### Changed
- Changed logic in `SimpleTransferProtocol` now block data and checkpoint downloading/uploading
  in parallel. Default parallel tasks is 10, but it could be changed by changing
  `SIMPLE_PROTOCOL_MAX_PARALLEL_TRANSFERS` environment variable

## [0.149.0] - 2023-12-23
### Added
- Added `KAMU_WORKSPACE` env var to handle custom workspace path if needed
- Added `event-bus` crate: a utility component based on Observer design pattern,
  which allows event producers and event consumers not to know about each other
- Applied `event-bus` component to inform consumers of dataset removal, dependency changes,
  task completions
- Added in-memory dataset dependency graph instead of continuous rescanning of all datasets:
   - the initial dependencies are computed on demand on first request
   - using `petgraph` project to represent dataset dependencies in the form of directed acyclic graph
   - further events like new/removed dependency or dataset removal update the graph
   - simplified GraphQL APIs and dataset removal check using new dependency graph
- Added prototype of flow management system:
   - flows are automatically launched activities, which are either dataset related or represent system process
   - flows can have a schedule configuration, using time delta or CRON expressions
   - flows system manages activation of flows according to the dynamically changing configuration
   - flows system manages triggering of dependent dataset flows, when their inputs have events
   - derived flows may have throttling settings
### Changed
- Integrated latest `dill=0.8` version, which removes a need in registering simple dependency binds
- Using new `dill=0.8` to organize bindings of structs to implemented traits via declarative attributes

## [0.148.0] - 2023-12-20
### Added
- GQL `currentPushSources` endpoint
### Changed
- GQL `currentSource` endpoint was deprecated in favor of new `currentPollingSource` endpoint

## [0.147.2] - 2023-12-19
### Fixed
- Cargo.lock file update to address [RUSTSEC-2023-0074](https://rustsec.org/advisories/RUSTSEC-2023-0074)

## [0.147.1] - 2023-12-15
### Fixed
- Legacy Spark ingest was failing to start a container when fetch source is pointing at a local FS file with a relative path

## [0.147.0] - 2023-12-13
### Changed
- Updates to support open-data-fabric/open-data-fabric#63
- Metadata chain will complain about `AddData` or `ExecuteTransform` events if there is no `SetDataSchema` event
- Push ingest no longer piggy-backs on `SetPollingSource` - it requires `AddPushSource` event to be present
- `DatasetWriter` will now validate that schema of the new data block matches the schema in `SetDataSchema` to prevent schema drift
### Added
- Name of the push source can optionally be specified in CLI command and REST API

## [0.146.1] - 2023-11-27
### Added
- New dataset permission for UI: `canSchedule`
- Added `kamu ui` feature flag to control availability of datasets scheduling

## [0.146.0] - 2023-11-24
### Added
- New `kamu ingest` command allows you to push data into a root dataset, examples:
  - `kamu ingest my.dataset data-2023-*.json` - to push from files
  - `echo '{"city": "Vancouver", "population": 675218}' | kamu ingest cities --stdin`
- New `/{dataset}/ingest` REST endpoint also allows you to push data via API, example:
  - Run API server and get JWT token: `kamu ui --http-port 8080 --get-token`
  - Push data: `echo '[{...}]' | curl -v -X POST http://localhost:8080/freezer/ingest -H 'Authorization:  Bearer <token>'`
- The `kamu ui` command now supports `--get-token` flag to print out the access token upon server start that you can use to experiment with API
### Changed
- Upgraded to `arrow v48`, `datafusion v33`, and latest AWS SDK

## [0.145.6] - 2023-10-30
### Fixed
- Jupyter image now correctly parses dataset aliases in multi-tenant repositories

## [0.145.5] - 2023-10-26
### Changed
- FlightSQL interface tweaks to simplify integration into `api-server`

## [0.145.4] - 2023-10-24
### Fixed
- `kamu ui` should run without specifying any auth secrets

## [0.145.3] - 2023-10-18
### Changed
- Demanding required env vars to be set before API server / Web UI server startup
- Custom error messages for non-valid session in GraphQL queries depending on the reason
### Fixed
- If access token points on unsupported login method, it's a client error (4xx), not (5xx)

## [0.145.2] - 2023-10-16
### Changed
- GitHub API results (login, token resolution, account queries) now have a runtime cache
  to avoid excessive number of external calls (and related call rate bans)

## [0.145.1] - 2023-10-13
### Changed
- GitHub Client ID now delivered as a part of runtime configuration for UI
### Fixed
- Crashes upon iterating multi-tenant local FS datasets with short dataset alias

## [0.145.0] - 2023-10-11
### Added
- Ability to login to a remote ODF server via CLI commands:
   - `kamu login` command opens platform's frontend login form and collects access token on success
   - `kamu logout` command drops previously saved access token
   - tokens can be stored both in local workspace as well as in user home folder
   - access tokens are attached as Bearer Authentication header in simple/smart protocol client requests
- ODF server handlers for simple/smart protocols correctly implement authentication & authorization checks
- ODF server URLs vary depending on multi-tenancy vs single-tenancy of dataset repository
### Changed
- Significantly reworked smart transfer protocol tests, support of multi-tenancy, authentication, authorization


## [0.144.1] - 2023-10-02
### Fixed
- Flight SQL + JDBC connector showing empty result for `GROUP BY` statements

## [0.144.0] - 2023-09-25
### Added
- New protocol adapter for [Arrow Flight SQL](https://arrow.apache.org/blog/2022/02/16/introducing-arrow-flight-sql/)
  - Using this adapter you can connect to `kamu` as JDBC data source from DBeaver, Tableau and other BI tools
  - To run Flight SQL server use `kamu sql server --flight-sql` command

## [0.143.0] - 2023-09-19
### Added
- Support for multi-tenant workspaces in Jupyter Notebook extension
- Support for GraphQL multi-tenant mode:
   - Added new endpoint for querying engine supported login methods
   - Added `AuthenticationService` and `AuthenticationProvider` concepts that implement login functionality
   - CLI authentication provider: login same as password with preconfigured accounts in `.kamucliconfig` files
   - Login issues and interprets Kamu-specific JWT tokens
   - GraphQL queries are expected to attach JWT tokens as Bearer authentication header
   - Modeling anonymous account sessions
   - Login guards in GraphQL write operations
   - Simple model for dataset permission queries
   - Login instructions and feature flags are sent as configuration in `kamu ui` mode
   - Implemented previously mocked account resolution API
### Fixed
- Failing transform operations in multi-tenant workspaces due to invalid propagation of dataset aliases
### Changed
- Updated WEB UI image to latest release 0.10.0
- GitHub OAuth functionality isolated in a separate component `kamu-adapter-oauth`
- GraphQL: filtering datasets based on logged account
- Unified and clarified namings in account-related data structures

## [0.142.1] - 2023-09-02
### Fixed
- `RecordsFormat` Utf8 issue when truncating strings
### Changed
- Updated `kamu-base:latest-with-data` image to use new DF-ingest-based datasets

## [0.142.0] - 2023-09-01
### Fixed
- Ignoring the downloads cache when `--fetch-uncacheable` flag is used
- Restored pre-sorting of events by `event_time` within one data slice in DataFusion-based ingest
- Performance degradation in local file copying due to async
- Race condition in Zip decompress step that caused file truncation

## [0.141.0] - 2023-08-28
### Fixed
- `datafusion` ingest will not crash on empty inputs when schema inference is enabled
### Added
- Added a warning when fetch cache is used to resume ingest: `Using cached data from X minutes ago (use kamu system gc to clear cache)`

## [0.140.0] - 2023-08-27
### Added
- **Experimental:** Data ingest using `DataFusion` engine
  - It's an entirely new implementation of data readers and merge strategies
  - It's often over **100x faster** than the `Spark`-based ingest as it has near-instant startup time (even avoids container overhead)
  - New merge strategies can work directly over S3 without downloading all data locally
  - It supports all existing data formats (Parquet, CSV, NdJson, GeoJson, Shapefile)
    - Some advanced CSV / Json reader options are not yet implemented, most notably `timestampFormat`
  - `Spark` is still used by default for compatibility. To start using `DataFusion` declare (a potentially no-op) `preprocess` step in your root dataset manifest ([see example](examples/currency_conversion/ca.bankofcanada.exchange-rates.daily.yaml))
  - `Spark`-based ingest will be removed in future versions with `DataFusion` becoming the default, however we are planning to support `Spark` and all other engines in the `preprocess` step, while `DataFusion` will still be handling the initial reading of data and merging of results
### Changed
- All examples where possible are now using `DataFusion` ingest

## [0.139.0] - 2023-08-17
### Added
- Prototyped authorization checks for CLI functionality based on OSO-framework:
   - for now the assumption is that all datasets are public
   - public datasets can be read by anyone, but written only by owner
   - authorization checks (Read, Write) integrated into every known CLI command or underlying service

## [0.138.0] - 2023-08-15
### Added
- GQL API now supports renaming and deleting datasets

## [0.137.0] - 2023-08-11
### Added
- CLI and GQL API now both support skipping N first records when querying data for the sake of pagination

## [0.136.0] - 2023-08-04
### Added
- Support multi-tenancy within S3-based dataset repository
### Changed
- Updated WEB UI image to latest release 0.8.0

## [0.135.0] - 2023-08-01
### Added
- New `kamu version` command that outputs detailed build information in JSON or YAML
  - `kamu --version` remains for compatibility and will be removed in future versions
- New `kamu system info` command that outputs detailed system information
  - Currently only contains build info but will be in future expanded with host environment info, docker/podman versions, and other things useful for diagnostics
- GQL API: New `updateReadme` mutation
### Changed
- GQL API: Moved dataset creation and event commit operations to `mutation`

## [0.134.0] - 2023-07-27
### Changed
- New engine I/O strategies allow ingest/transform to run over datasets in remote storage (e.g. S3) even when engine does not support remote inputs
- Improved credential reuse in S3-based dataset repository
- Simplified S3 tests

## [0.133.0] - 2023-07-17
### Changed
- Lots of internal improvements in how data is being passed to engines
- All engine inputs are now mounted as individual files and as read-only to tighten up security
- Using an updated Spark engine image

## [0.132.1] - 2023-07-13
### Fixed
- S3 ObjectStore is now properly initialized from standard AWS environment variables

## [0.132.0] - 2023-07-12
### Added
- Initial support for CLI-only local multi-tenant workspaces and resolving multi-tenant dataset references
### Changed
- Improved `--trace` feature to output detailed async task breakdown
### Fixed
- Data hashing will no longer stall the event main loop thread

## [0.131.1] - 2023-06-27
### Fixed
- Resolved wrong cache directory setting for ingest tasks

## [0.131.0] - 2023-06-23
### Changed
- Internal: isolated infra layer from direct access to WorkspaceLayout / DatasetLayout to support different layouts or non-local stores in future
- Workspace version #2: storing remote aliases configuration as a part of dataset info-repo

## [0.130.1] - 2023-06-19
### Added
- Improved tracing and error handling in the GQL API

## [0.130.0] - 2023-06-16
### Added
- New `knownEngines` GQL API for displaying a list of recommended engines in Web UI

## [0.129.0] - 2023-06-15
### Added
- Event-sourced implementation of the basic but functional task system
### Changed
- Upgraded to latest `datafusion`

## [0.128.5] - 2023-06-13
### Added
- Task system prototyping (in-memory backend + GQL API)
### Changed
- More tracing instrumentation for Query service, and ObjectStore builders
### Fixed
- Caught root cause of platform's S3 data querying issues

## [0.128.0] - 2023-05-31
### Added
- New `kamu --trace` flag will record the execution of the program and open [Perfetto UI](https://perfetto.dev/) in a browser, allowing to easily analyze async code execution and task performance. Perfetto support is still in early stages and needs more work to correctly display the concurrent tasks.
- Added a few common command aliases: `ls -> list`, `rm -> delete`, `mv -> rename`

## [0.127.1] - 2023-05-29 (**BREAKING**)
### Fixed
- Handle "Interrupted system call" error when waiting for container to spawn.

## [0.127.0] - 2023-05-29 (**BREAKING**)
### Changed
-  Upgraded to new `spark` engine image that better follows the ODF spec regarding the timestamp formats. This may cause schema harmonization issues when querying the history of old datasets.
### Added
- Experimental support for new [`datafusion` engine](https://github.com/kamu-data/kamu-engine-datafusion) based on [Apache Arrow DataFusion](https://github.com/apache/arrow-datafusion). Although it's a batch-oriented engine it can provide a massive performance boost for simple filter/map operations. See the [updated documentation](https://docs.kamu.dev/cli/supported-engines/) for details and current limitations.

## [0.126.2] - 2023-05-26
### Fixed
- AWS S3 object store is getting proper credentials from already resolved AWS SDK cache

## [0.126.1] - 2023-05-26
### Fixed
- Silent reaction on missing AWS environment variables when constructing S3 object store

## [0.126.0] - 2023-05-26
### Changed
- Refactoring of query service to support S3-based dataset repositories

## [0.125.1] - 2023-05-22
### Fixed
- Container will be considered ready only when reaching `running` status, not `created`

## [0.125.0] - 2023-05-22
### Changed
- Refactoring of container process handling to unify termination and cleanup procedure
### Added
- Containerized ingest will display fetch progress
### Fixed
- Spinners displayed by `pull`/`push` commands sometimes were not animating or refreshing too frequently

## [0.124.1] - 2023-05-17
### Changed
- Smart transfer protocol: improved resilience to web-socket idle timeouts during long push flows

## [0.124.0] - 2023-05-14
### Changed
- Limiting use of `curl` dependency to FTP
- FTP client is now an optional feature. It's still enabled in release but off by default in dev to speed up builds.

## [0.123.1] - 2023-05-14
### Changed
- Build improvements
- Excluding most of `openssl` from the build
- Removed `--pull-test-images` flag from `kamu init` command in favor of pulling images directly during tests

## [0.123.0] - 2023-05-12
### Fixed
- Verification of data through reproducibility should ignore differences in data and checkpoint sizes

## [0.122.0] - 2023-05-11
### Fixed
- `kamu add` command no longer fails to deduplicate existing datasets
- Tracing spans in logs no longer interfere with one another in concurrent code
### Changed
- Improved dataset creation logic to make it more resilient to various failures
- Improved `kamu add` command error handling

## [0.121.1] - 2023-05-06
### Fixed
- Preserving previous watermark upon fetch step returning no data

## [0.121.0] - 2023-05-05 (**BREAKING**)
### Changed
- Deprecated `.kamu/datasets/<dataset>/cache` directory - a workspace upgrade will be required (see below)
- Support ingest source state per [ODF RFC-009](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/009-ingest-source-state.md)
- Introduced workspace-wide cache in `.kamu/cache`
- Introduced workspace versioning and upgrade procedure via `kamu system upgrade-workspace` command
- Upgraded to latest `datafusion` and `arrow`
### Added
- New `kamu system gc` command to run garbage collector (currently only cleans up cache)

## [0.120.1] - 2023-05-01
### Fixed
- Improved recovery after aborting smart protocol push/pull operations

## [0.120.0] - 2023-04-20
### Added
- Smart Transfer Protocol now supports pushing into local filesystem workspace repository.
  It can be activated via:
   `kamu push <dataset_name> --to odf+http://<server-address>:<port>/<dataset_name>`.
  I.e., run API server in one Kamu workspace directory, where you intend to push `my-dataset`to:
   `kamu system api-server --http-port=35433`
  and push from the Kamu workspace directory, where `my-dataset` is stored:
   `kamu push my-dataset --to odf+http://localhost::35433/my-dataset`
### Changed
- Upgraded to latest `datafusion` and `arrow`
- Updated to multi-tenant references and aliases in accordance with ODF spec
- New datasets no longer use staging area before `DatasetBuilder` finishes them

## [0.119.0] - 2023-04-10
### Added
- Smart Transfer Protocol: implemented Push flow for S3-based dataset repository only.
  Does not work with the local workspace yet.

## [0.118.0] - 2023-04-06
### Fixed
- Updated IPFS gateway status code handling after upstream fixes to correctly report "not found" status (#108)

## [0.117.0] - 2023-04-03
### Changed
- Revised workspace dependencies management:
  - Sharing single definition of common dependencies between modules
  - Using `cargo-deny` utility for dependencies linting
- Migrated to official S3 SDK (got rid of unmaintained `Rusoto` package)
- Moved developer's guide to this repository

## [0.116.0] - 2023-03-28
### Added
- Smart Transfer Protocol: implemented Pull flow based on web-sockets. It can be activated via:
   `kamu pull odf+http://<server-address>:<port>/<dataset_name>`.
  I.e., run API server in one Kamu workspace directory, where a `my-dataset` dataset is present:
   `kamu system api-server --http-port=35433`
  and pull from another Kamu workspace directory:
   `kamu pull odf+http://localhost::35433/my-dataset`
- S3-based dataset repository implementation
### Changed
- Improved status codes and error handling in API server's routes for Simple Transfer Protocol

## [0.115.0] - 2023-03-19
### Changed
- Updated to new `rustc`
- Updated to latest `datafusion` and `arrow`
- Improved release procedure

## [0.114.3] - 2023-03-18
### Changed
- Migrated engine images from Docker Hub to `ghcr.io`

## [0.114.2] - 2023-03-13
### Fixed
- Fixed JSON serialization of some datasets by enabling `chrono-tz` feature in `arrow` that became optional

## [0.114.1] - 2023-03-12
### Fixed
- `kamu pull` will not panic on root datasets that don't define a polling source and will consider them up-to-date

## [0.114.0] - 2023-03-12
### Added
- `kamu add` command now supports reading from STDIN

## [0.113.0] - 2023-03-11
### Changed
- Upgraded major dependencies

## [0.112.0] - 2023-02-19
### Added
- New GraphQL API for dataset creation and committing new blocks

## [0.111.0] - 2023-02-16
### Added
- GraphQL API exposes current vocabulary as a part of dataset's metadata

## [0.110.1] - 2023-02-10
### Fixed
- Fixed GraphQL API issues with TransformInput structures with the alias name that is different from dataset name

## [0.110.0] - 2023-02-09
### Changed
- Improved reaction of `kamu inspect schema` and `kamu tail` on datasets without schema yet
- GraphQL schema and corresponding schema/tail responses now assume there might not be a dataset schema yet
- Web-platform version upgraded after GraphQL API changes

## [0.109.0] - 2023-02-05
### Fixed
- Lineage and transform now respect names of datasets in the `SetTransform` metadata events, that may be different from names in a workspace

## [0.108.0] - 2023-01-30
### Fixed
- Upgrade to Flink engine prevents it from crashing on checkpoints over 5 MiB large

## [0.107.0] - 2023-01-25 (**BREAKING**)
### Changed
- Major upgrade of Apache Flink version
- No updates to existing datasets needed, but the verifiability of some datasets may be broken (since we don't yet implement engine versioning as per ODF spec)
### Added
- Flink now supports a much nicer temporal table join syntax:
  ```sql
  SELECT
    t.event_time,
    t.symbol,
    p.volume as volume,
    t.price as current_price,
    p.volume * t.price as current_value
  FROM tickers as t
  JOIN portfolio FOR SYSTEM_TIME AS OF t.event_time AS p
  WHERE t.symbol = p.symbol
  ```
- We recommend using `FOR SYSTEM_TIME AS OF` join syntax as replacement for old `LATERAL TABLE` joins
- Determinism of Flink computation should be improved

## [0.106.0] - 2023-01-19
### Changed
- Upgrade to stable version of `arrow-datafusion`

## [0.105.0] - 2023-01-13
### Fixed
- Upgraded `sparkmagic` dependency and removed hacks to make it work with latest `pandas`
- Returning `[]` instead of empty string for no data in GQL
### Changed
- Improved testing utilities
- Refactored commit procedure

## [0.104.0] - 2022-12-28
### Added
- Installer script that can be used via `curl -s "https://get.kamu.dev" | sh`
- Unified table output allowing commands like `kamu list` to output in `json` and other formats

## [0.103.0] - 2022-12-23
### Changed
- Major upgrade to latest versions of `flatbuffers`, `arrow`, `datafusion`, and many more dependencies

## [0.102.2] - 2022-12-08
### Change
- Fixed Web UI server code to match `axum-0.6.1`

## [0.102.1] - 2022-12-08
### Changed
- Dependencies upgrade
- Demo environment synchronized

## [0.102.0] - 2022-11-18
### Changed
- Upgraded embedded Web UI to the latest version

## [0.101.0] - 2022-11-17
### Added
- Made core images configurable for customization and ease of experimentation
### Changed
- Updated to latest Jupyter image and all other dependencies

## [0.100.2] - 2022-11-17
### Fixed
- CLI parser crash on `kamu repo alias add/delete` subcommand

## [0.100.1] - 2022-11-17
### Fixed
- CLI parser crash on `kamu sql server --livy` subcommand

## [0.100.0] - 2022-11-14
### Added
- More elaborate SQL error messages propagated from DataFusion via GraphQL API
### Changed
- Upgraded rust toolchain to fix `thiserror` issues. Backtrace feature is now considered stable
- Fixed issues with `ringbuf` library updates
- Updates related to breaking changes in `clap`
- Utilized value parsing capabilities from `clap` to simplify argument conversions
### Fixed
- Field 'total_count' in pagination views of GraphQL API should be mandatory

## [0.99.0] - 2022-10-01
### Added
- Support custom headers when fetching data from a URL (e.g. HTTP `Authorization` header)

## [0.98.0] - 2022-09-05
### Added
- Progress indication when syncing datasets to and from remote repositories
### Changed
- Upgraded to new `rust` toolchain and latest dependencies

## [0.97.1] - 2022-08-19
### Fixed
- Output truncation in `kamu config *` commands

## [0.97.0] - 2022-08-05 (**BREAKING**)
### Added
- Metadata blocks now contain sequence number (breaking format change!)
- Optimized sync operations for diverged datasets using sequence number in blocks
### Fixed
- Panic when pulling a non-existing dataset

## [0.96.0] - 2022-07-23
### Added
- Support for ingesting Parquet format, a new kind of ReadStep in ODF protocol

## [0.95.0] - 2022-07-15
### Added
- New `kamu reset` command that reverts the dataset back to the specified state
- New `kamu push --force` switch to overwrite diverged remote dataset with a local version
- New `kamu pull --force` switch to overwrite diverged local dataset with a remote version
### Fixed
- Improved the `kamu log` command's performance on datasets with high block counts and introduced a `--limit` parameter

## [0.94.0] - 2022-06-22
### Added
- `kamu list --wide` now shows the number of blocks and the current watermarks
- Iterating on Web3 demo

## [0.93.1] - 2022-06-17
### Fixed
- Fixed `completions` command that panicked after we upgraded to new `clap` version

## [0.93.0] - 2022-06-16
### Added
- By default, we will resolve IPNS DNSLink URLs (e.g. `ipns://dataset.example.org`) using DNS query instead of delegating to the gateway. This is helpful when some gateway does not support IPNS (e.g. Infura) and in general should be a little faster and provides more information for possible debugging

## [0.92.0] - 2022-06-08
### Added
- `kamu system ipfs add` command that adds dataset to IPFS and returns the CID - it can be used to skip slow and unreliable IPNS publishing
### Fixed
- Engine runtime error when it was incorrectly using a `.crc` file instead of a parquet data file

## [0.91.0] - 2022-06-05
### Changed
- Clean up cached data files upon successful commit to save disk space
- Push `cache` directory of datasets to remote repositories
  - This is a temporary measure to allow resuming heavy-weight ingest actions from checkpoints

## [0.90.0] - 2022-06-04
### Added
- Experimental support for templating of ingest URLs with environment variables:
```yaml
fetch:
  kind: url
  url: "https://example.org/api/?apikey=${{ env.EXAMPLE_ORG_API_KEY }}"
```
- Experimental support for containerized fetch steps:
```yaml
fetch:
  kind: container
  image: "ghcr.io/kamu-data/example:0.1.0"
  env:
    - name: SOME_API_KEY
```
### Changed
- Flag `kamu pull --force-uncacehable` was renamed to `--fetch-uncacheable`

## [0.89.0] - 2022-05-22
### Added
- When pushing to IPNS execute `ipfs name publish` even when data is up-to-date to extend the lifetime of the record.

## [0.88.0] - 2022-05-19
### Added
- Support pushing datasets to IPFS via IPNS URLs `kamu push <dataset> ipns://<key_id>`

## [0.87.0] - 2022-05-16 (**BREAKING**)
### Changed
- We got rid of `.kamu.local` volume directory in favor of keeping all dataset data under `.kamu/datasets/<name>` folders. This unifies the directory structure of the local workspace with how datasets are stored in remote repositories, and makes it easier to sync datasets to and from.
### Added
- Support for `ipns://` URLs in `kamu pull`

## [0.86.0] - 2022-05-16 (**BREAKING**)
### Changed
- Implements [ODF RFC-006](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/006-checkpoints-as-files.md) to store checkpoints as files and reference them using physical hashes
- Data files are now named and stored according to their physical hashes, as per ODF spec
- Above changes also affect the repository format
- Upgraded to `rustc-1.62.0` and latest dependencies
- Improved error handling and reporting
### Added
- Support for [ODF: Simple Transfer Protocol](https://github.com/open-data-fabric/open-data-fabric/blob/2e43c39a484309b2726a015dc3c10e4cfb9fd590/rfcs/007-simple-transfer-protocol.md) for syncing datasets to/from remotes
- Support for URL-based remote references, e.g. `kamu pull http://my.repo.org/some/dataset --as my.dataset`
  - URLs are also allowed for pull/push aliases
- Auto-deriving local names from remote reference, e.g. `kamu pull http://my.repo.org/some/dataset` will pull into `dataset`
- Support for IPFS source (via HTTP Gateway), e.g. `kamu pull ipfs://bafy...aabbcc/some/dataset`
  - IPFS gateway is configurable
  - To use your local IPFS daemon as gateway do `kamu config --user set protocol.ipfs.httpGateway "http://localhost:8080"`
### Fixed
- Truncation of `kamu.log` in visual mode

## [0.85.1] - 2022-04-09
### Fixed
- Don't panic in `kamu ui` when there is no default browser set

## [0.85.0] - 2022-04-09
### Changed
- Updated to latest ODF schemas
- Unpacked dataset descriptions in GQL
- Updated Web UI
- Extended GQL metadata block type with mock author information

## [0.84.1] - 2022-04-08
### Added
- Web UI embedding into macOS build

## [0.84.0] - 2022-04-08
### Added
- Early Web UI prototype is now available via `kamu ui` command

## [0.83.0] - 2022-03-30
### Added
- Using code generation for GQL wrappers around ODF types
- Extended GQL API with root source metadata

## [0.82.0] - 2022-03-22
### Added
- Added more libraries into Jupyter image (including `xarray`, `netcdf4`, and `hvplot`).
- Improved examples and demo environment.

## [0.81.1] - 2022-03-16
### Fixed
- Upgrading Spark engine that fixes merge strategies producing unnecessary updates.
- Fixed `filesGlob` entering infinite loop when last file does not result in a commit (no new data to ingest).

## [0.81.0] - 2022-02-19
### Changed
- GQL `tail` query will now return `DataQueryResult` containing schema information instead of raw `DataSlice`.

## [0.80.0] - 2022-02-19
### Added
- GQL API now supports executing arbitrary SQL queries (using `datafusion` engine).
### Changed
- Removed use of default values from GQL schema.
- Upgraded to latest `arrow` and `datafusion`.

## [0.79.0] - 2022-02-08
### Added
- `kamu inspect schema` now supports JSON output.
### Changed
- Upgraded to `datafusion` version 6.

## [0.78.2] - 2022-01-27
### Added
- Added `currentPage` field to the GQL pagination info.

## [0.78.1] - 2022-01-24
### Changed
- Upgraded to latest version of `dill` and other dependencies.

## [0.78.0] - 2022-01-17
### Added
- Evolving the GraphQL API to support multiple `MetadataEvent` types.

## [0.77.1] - 2022-01-17
### Fixed
- CORS policy was too strict not allowing any headers.
- Small CLI parsing tweaks.

## [0.77.0] - 2022-01-16
### Added
- New crate `kamu-adapter-graphql` provides GraphQL interface for ODF repositories.
- New command `kamu system api-server` runs HTTP + GraphQL server over current Kamu workspace with built-in GQL Playground UI.
- New command `kamu system api-server gql-query` executes single GraphQL query and writes JSON output to stdout.
- New command `kamu system api-server gql-schema` dumps GraphQL API schema to stdout.

## [0.76.0] - 2022-01-14
### Changed
- Maintenance release - no user-facing changes.
- Migrated from explicit threading to `tokio` async.
- Better separation of architectural layers.
- Improved error handling.

## [0.75.1] - 2022-01-05
### Fixed
- Added more validation on events that appear in `DatasetSnapshot`s.
- Fix flag completion after `clap` crate upgrade.

## [0.75.0] - 2022-01-04 (**BREAKING**)
### Changed
- Implements [ODF RFC-004](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/004-metadata-extensibility.md).
- Workspaces will need to be re-created. This is the last major metadata format change - we will be working on stabilizing metadata now.
- Some manifest formats have changed and will need to be updated.
  - `DatasetSnapshot` needs to specify `kind` field (`root` or `derivative`)
  - `DatasetSnapshot.source` was replaced with `metadata` which is an array of metadata events

## [0.74.0] - 2021-12-28 (**BREAKING**)
### Changed
- Implements [ODF RFC-003](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/003-content-addressability.md).
- Workspaces will need to be re-created. Sorry again!
- Some manifest formats have changed and will need to be updated.
  - `Manifest.apiVersion` renamed to `version`
  - `DatasetSnapshot.id` renamed to `name`
  - `DatasetSourceDerivative.inputs` should now specify `id` (optional) and `name` (required)
  - `TemporalTable.id` renamed to `name`
- Datasets now have a globally unique identity.
  - IDs can be viewed using `kamu log -w`
- Metadata format switched to a much faster and compact `flatbuffers`.
  - You can still inspect it as YAML using `kamu log --output-format yaml`

## [0.73.0] - 2021-12-11 (**BREAKING**)
### Changed
- Implements [ODF RFC-002](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/002-logical-data-hashes.md).
- Engines are no longer responsible for data hashing - a stable hash algorithm is implemented in `kamu`
- Pending data part files and checkpoints will be stored in `cache` directory along with other ingest artifacts
### Added
- A fully working implementation of data integrity checks
- `kamu verify` command now accepts `--integrity` flag to only check data hashes without replaying transformations

## [0.72.0] - 2021-12-07 (**BREAKING**)
### Changed
- Implements [ODF RFC-001](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/001-record-offsets.md) that adds record offset system column.

## [0.71.0] - 2021-11-29
### Changed
- Made engine timeouts configurable
- Better error logging
- Upgrade `rustc` and dependencies

## [0.70.0] - 2021-11-07
### Changed
- Upgraded to latest `rustc`
- Upgraded to latest dependencies

## [0.69.0] - 2021-10-25
### Added
- The `verify` command now accepts root datasets and in future will perform data integrity check
### Fixed
- The `up-to-date` status reporting when pulling derivative datasets

## [0.68.0] - 2021-10-16
### Fixed
- `tail` command will truncate cells that are too long and mask binary types for human-friendly output
- Fetch overrides will no longer interfere with regular caching

## [0.67.0] - 2021-10-02
### Added
- Engine provisioning now support concurrency limit (via `engine.maxConcurrency` config option)
### Fixed
- When running in host networking mode (e.g. in container) the engine concurrency will be set to `1` to prevent engine instances from interfering with one another

## [0.66.0] - 2021-10-01
### Changed
- Major logging system improvements (switched from `slog` to `tracing`)

## [0.65.2] - 2021-09-29
### Fixed
- SQL shell does not use temp directory for shell init script to avoid extra mounts

## [0.65.1] - 2021-09-29
### Fixed
- Ingest errors will be correctly reported under `podman` where exit code was taking precedence over error specified in the engine response file

## [0.65.0] - 2021-09-29
### Changed
- Coordinator now communicates with engines via `gRPC` protocol as specified by ODF spec
- Above lets us display readable errors to the user without them needing to dig through log files

## [0.64.0] - 2021-09-11
### Changed
- Switched to BSL code license. See [License FAQ](docs/license_faq.md) for more information about this change.

## [0.63.0] - 2021-09-03
### Fixed
- Data exchange with the engines not uses `.kamu/run` directory, so on systems that run Docker in VMs (Linux, Windows) it's no longer necessary to add extra mounts for the temp directories

## [0.62.2] - 2021-08-30
### Fixed
- Adding few workarounds around bugs in Arrow / DataFusion related to working with DECIMAL and TIMESTAMP types

## [0.62.1] - 2021-08-28
### Fixed
- Allowing Flink engine to run under host network namespace, for the "podman-in-docker" scenario

## [0.62.0] - 2021-08-26
### Changed
- Some internal improvements

## [0.61.1] - 2021-08-25
### Added
- Some internal convenience commands for image manipulation

## [0.61.0] - 2021-08-25
### Added
- New `kamu inspect schema` command that can display the DDL-style schema and the underlying physical Parquet schema of a dataset

## [0.60.0] - 2021-08-24
### Added
- New `kamu tail` command allows to inspect last few records in a dataset
- The `kamu sql` command now supports experimental [DataFusion](https://github.com/apache/arrow-datafusion) engine that can execute SQL queries extremely fast. It doesn't have a shell yet so can only be used in `--command` mode, but we will be expanding its use in the future.

## [0.59.0] - 2021-08-18
### Added
- Ability to delete datasets in remote repositories via `kamu delete` command

## [0.58.1] - 2021-08-17
### Fixed
- Upgraded Spark engine brings better error handling for invalid event times

## [0.58.0] - 2021-08-17
### Added
- New `kamu search` command allows listing and searching for datasets in remote repositories

## [0.57.0] - 2021-08-16
### Added
- `kamu inspect lineage` now provides HTML output and can show lineage graph in a browser

## [0.56.0] - 2021-08-16
### Changed
- Upgrade to latest Spark and Livy
- Fixes some issues with geometry types in notebooks and SQL shell

## [0.55.0] - 2021-08-15
### Added
- New `kamu inspect query` command for derivative transform audit
- `kamu log` now supports Yaml output and filtering

## [0.54.0] - 2021-08-15
### Added
- New `kamu inspect lineage` command that shows dependency tree of a dataset
### Changed
- The `kamu list depgraph` command was removed in favor of a specialized lineage output type: `kamu inspect lineage --all -o dot`

## [0.53.0] - 2021-08-13
### Fixed
- Upgrading Spark engine with a workaround for upstream bug in Shapefile import
- Engine image pulling status freezes

## [0.52.0] - 2021-08-13
### Added
- New `kamu verify` command that can attest that data in the dataset matches what's declared in metadata
### Fixed
- Spark engines will not produce an empty block when there were no changes to data

## [0.51.0] - 2021-08-08
### Added
- `kamu pull` now supports `--fetch` argument that lets you override where data is ingested from, essentially allowing to push data into a dataset in addition to pulling from the source

## [0.50.0] - 2021-08-05
### Changed
- Renamed `remote` to `repo` / `repository` to be consistent with ODF spec

## [0.49.0] - 2021-08-05
### Added
- Datasets can now be associated with remote repositories for ease of pulling and pushing
- `push` and `pull` commands now allow renaming the remote or local datasets
### Fixed
- Improved error reporting of invalid remote credentials
- Ingest will not create a new block if neither data now watermark had changed

## [0.48.2] - 2021-07-31
### Fixed
- Dependency error in `remote` commands
- Remove incorrect `.gitignore` file generation

## [0.48.1] - 2021-07-26
### Fixed
- `sql` command failing on OSX

## [0.48.0] - 2021-07-23
### Added
- Terminal pagination in `log` command

## [0.47.0] - 2021-07-12
### Fixed
- Upgrading to newer Jupyter and Sparkmagic (fixes some issues in notebooks)
- Better error handling
### Added
- Environment variable completions

## [0.46.0] - 2021-07-11
### Changed
- Multiple internal improvements
- Support for host networking with `podman`
- Support for running standalone Livy for using `kamu` under JupyterHub

## [0.45.0] - 2021-06-26
### Fixed
- Updated Spark engine version to fix networking issue under `podman`
- Updated `rustc` and dependencies

## [0.44.0] - 2021-06-11
### Fixed
- Support for Zip files that cannot be decoded in a streaming fashion.
- Dependency upgrades.

## [0.43.1] - 2021-06-06
### Fixed
- Increased socket check timeout to prevent `kamu sql` trying to connect before Spark server is fully up.

## [0.43.0] - 2021-06-06
### Added
- New `kamu config` command group provides `git`-like configuration.
- Experimental support for `podman` container runtime - a daemon-less and root-less alternative to `docker` that fixes the permission escalation problem. To give it a try run `kamu config set --user engine.runtime podman`.
### Fixed
- The `kamu notebook` command no longer fails if `kamu` network in `docker` was not cleaned up.

## [0.42.0] - 2021-06-05
### Changed
- Upgraded Flink engine to latest `v1.13.1`
- Improved empty data block handling in metadata
- Improved some CLI output format

## [0.41.0] - 2021-05-08
### Added
- `zsh` completions support (via `bashcompinit`)
### Fixed
- Improved error handling of pipe preprocessing commands
### Changed
- Replaced `io.exchangeratesapi.daily.usd-cad` dataset in examples with `ca.bankofcanada.exchange-rates.daily` as it became for-profit.

## [0.40.1] - 2021-05-02
### Fixed
- Improved error handling when `kamu sql` is run in an empty workspace
### Changed
- Upgraded to latest dependencies

## [0.40.0] - 2021-04-29
### Added
- Implemented `sql server` command - now it's possible to run Thrift server on a specific address/port and connect to it remotely.

## [0.39.0] - 2021-04-25
### Added
- Added `--replace` flag to the `add` command allowing to delete and re-add a dataset in a single step.

## [0.38.3] - 2021-04-23
### Fixed
- An error in the `sql` command help message
- Release binaries will now be packaged as `kamu`, not `kamu-cli`

## [0.38.2] - 2021-04-18
### Added
- Detailed help and examples to all CLI commands
- Dependency bump

## [0.38.1] - 2021-04-08
### Changed
- Bumped Spark engine version

## [0.38.0] - 2021-03-28 (**BREAKING**)
### Changed
- Maintenance release
- Upgraded to latest rust toolchain and dependencies
- Updated `flatbuffers` version that includes support for optional fields - this changes binary layout making this new version incompatible with metadata generated by the previous ones
### Fixed
- Uncacheable message will no longer obscure the commit message

## [0.37.0] - 2020-12-30 (**BREAKING**)
### Changed
- Metadata restructuring means you'll need to re-create your datasets
- Data files as well as checkpoints are now named with the hash of the block they are associated with
- Protocol between coordinator and engines was modified to pass data files (in the right order) as well as checkpoints explicitly
- Intermediate checkpoints are now preserved (for faster validation and resets)
- Vocabulary has been incorporated into the metadata block (ODF `0.17.0`)
- Lazily computing dataset summaries
- Upgraded dependencies
- Happy New Year!

## [0.36.0] - 2020-11-16
### Changed
- Engine errors will not list all relevant log files
- UI improvements

## [0.35.0] - 2020-11-14
### Added
- Initial support for `S3` as a remote backend

## [0.34.0] - 2020-11-09
### Added
- Initial version of `remote` management
- Initial version of `push` / `pull` commands working with `remote`
- Local file system `remote` backend implementation

## [0.33.0] - 2020-11-01
### Changed
- Upgraded the Spark engine to Spark 3.0

## [0.32.0] - 2020-10-31
### Added
- Support for `flatbuffers` metadata encoding.
- Using `flatbuffers` format for achieving true stable hashes of metadata.
- Aligned metadata with ODF `v0.16.0`.

## [0.31.0] - 2020-10-08
### Added
- `pull` command now supports `--force-uncacheable` flag for refreshing uncacheable datasets.

## [0.30.1] - 2020-09-07
### Fixed
- Add back `.gitignore` file when creating local volume dir.

## [0.30.0] - 2020-09-05
### Changed
- This version is a complete re-write of the application from **Scala** into
  **Rust**. It is mostly on par with the functionality of the previous version
  but has many improvements. Most notably, all interactions not involving
  engines (which are still heavy and run in `docker`) are blazing fast.

## [0.23.0] - 2020-08-22
### Changed
- Updated to latest ODF schema

## [0.22.0] - 2020-07-15
### Added
- `#26`: Follow redirects when fetching data from URL
### Changed
- Follow ODF spec on metadata `refs`

## [0.21.0] - 2020-07-12
### Fixed
- Encoding issue in `DatasetSummary` manifest
### Changed
- Upgraded to use ODF resources

## [0.20.0] - 2020-06-30
### Added
- Windows is somewhat supported now

## [0.19.0] - 2020-06-28
### Changed
- Improving Windows support by removing Hadoop FS dependencies

## [0.18.2] - 2020-06-26
### Changed
- Upgraded Flink engine to `0.3.3`

## [0.18.1] - 2020-06-25
### Changed
- Upgraded Flink engine to `0.3.0`

## [0.18.0] - 2020-06-23
### Added
- Watermarking support

## [0.17.0] - 2020-06-14
### Added
- Added support for [Apache Flink](https://github.com/kamu-data/kamu-engine-flink) engine!

## [0.16.0] - 2020-05-25
### Changed
- Improve sort order of glob-based file sources
- Spark engine will persist events ordered by event time

## [0.15.0] - 2020-05-09
### Added
- `purge` command now supports `--recursive` flag
- Internal improvements and refactoring

## [0.14.0] - 2020-05-03
### Changed
- Consolidating more logic into `engine.spark`

## [0.13.0] - 2020-05-02
### Added
- New `log` command
### Changed
- Use `SHA-256` for dataset and metadata hashing
- The concept of `volume` was converted into `remote`
- Metadata refactoring to isolate engine-specific query parameters
- Metadata refactoring of root/derivative sources
- Moved most ingest logic into coordinator
- Moved transform batching logic into coordinator

## [0.12.1] - 2020-03-22
### Fixed
- Snapshot merge strategy was completely broken

## [0.12.0] - 2020-03-21
### Changed
- Use dataset caching for faster hash computation

## [0.11.0] - 2020-03-08
### Added
- Human-readable formatting support (e.g. in `list` command)

## [0.10.1] - 2020-03-08
### Fixed
- Some issues with `list` and `add` commands

## [0.10.0] - 2020-03-08
### Added
- `list` command now shows data size, number of records, and last pulled time
- `add` command now accounts for dataset dependency order

## [0.9.0] - 2020-03-08
### Changed
- Using new metadata chain prototype!

## [0.8.0] - 2020-01-12
### Added
- Experimental support for remote S3 volumes

## [0.7.1] - 2019-12-29
### Changed
- Bumped ingest version

## [0.7.0] - 2019-12-29
### Changed
- Using snake_case dataset vocabulary

## [0.6.0] - 2019-12-15
### Added
- Richer set of CSV reader options
### Fixed
- Recursive pull concurrency issues

## [0.5.0] - 2019-12-09
### Added
- New `fetchFilesGlob` data source that can load multiple data files at once
- Event time is now a core part of the datasets
### Fixed
- Snapshot merge strategy de-duplicates input rows now

## [0.4.0] - 2019-11-24
### Added
- Basic SQL templating feature
### Fixed
- The `purge` command will no longer delete the dateset

## [0.3.0] - 2019-11-21
### Added
- Command to generate `bash` completions
- Keeping a CHANGELOG
