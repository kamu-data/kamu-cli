# Dataset Sync — Architecture

> **Status:** in production; covers copying datasets between a local workspace and remote
> repositories: `SyncService`, the Simple and Smart Transfer Protocols on both the client and
> the server side, `kamu push`, remote repositories and aliases, and IPFS. Behaviour that
> surprises newcomers is listed in [§12](#12-testing--gotchas).
> Type names and paths below are drawn from source — when they drift, treat the source as canonical
> and update this page.

---

## Agent / newcomer quick-start

**At a glance.**

- A dataset is a content-addressed metadata chain plus data and checkpoint objects named by their
  hashes. Copying it means: find the blocks the destination lacks, copy the objects they reference,
  append the blocks, and move the destination's `HEAD`.
- **`SyncService`** does that between two **sync refs** — a local dataset, a local dataset to be
  created, or a remote dataset behind a URL — and picks a protocol from the URLs
  ([§5](#5-choosing-a-protocol)).
- A pull into a local dataset stops before `HEAD`: **`SyncFromJob`** commits the new blocks in a
  transaction of its own ([dataset-operations.md](dataset-operations.md)). A push runs as
  **`SyncToJob`**.
- The **Simple Transfer Protocol** needs only readable files on the remote (`refs/head`, `blocks/`,
  `data/`, `checkpoints/`) over the local filesystem, S3 or HTTP; the client does all the
  comparison work.
- The **Smart Transfer Protocol** (`odf+http(s)://`) talks to a Kamu node over a WebSocket: the
  server computes the block delta, ships the blocks as one tarball, and hands out URLs (often
  presigned S3 URLs) for the objects, which the client transfers in parallel. It is the only way to
  *write* to a remote node.
- `kamu pull` syncs datasets with a pull alias, `kamu push` always syncs, and the Kamu node serves
  both protocols.

**Where to start reading, by intent:**

| You want to… | Start at |
| --- | --- |
| Know the ODF concepts this builds on | [§2 ODF concepts](#2-odf-concepts) |
| See which protocol a sync uses | [§5 Choosing a protocol](#5-choosing-a-protocol) |
| Follow a Simple Transfer Protocol sync | [§6 Simple Transfer Protocol](#6-simple-transfer-protocol) |
| Follow a smart pull or push, client and server | [§7 Smart Transfer Protocol](#7-smart-transfer-protocol) |
| Understand `kamu push` and remote aliases | [§8 Push](#8-push), [§9 Remote repositories and aliases](#9-remote-repositories-and-aliases) |
| Know who may read or write over the wire | [§10 Authorization](#10-authorization) |
| Find the file for X | [§13 Reference map](#13-filecrate-reference-map) |

---

## 1. Purpose & scope

This page covers how one dataset is copied from a source to a destination, whichever side is
remote, and the server endpoints that let other clients copy from and to a Kamu node.

Out of scope, each with its own owner:

| Topic | Owner |
| --- | --- |
| When `kamu pull` syncs a dataset, how pull requests and local aliases are resolved, how sync jobs are scheduled and authorized among other jobs | [dataset-pull.md](dataset-pull.md) |
| How the update task runs a sync job on the server | [task-system.md](task-system.md) |
| How the server reacts to a dataset changed by a push: flows, sensors | [flow-system.md](flow-system.md) |
| How `HEAD` updates post `DatasetReferenceMessage` | [dataset-operations.md](dataset-operations.md#3-committing-head) |
| The wire format of the Smart Transfer Protocol messages | the ODF [OpenAPI](https://github.com/open-data-fabric/open-data-fabric/blob/master/contracts/transfer/smart-transfer-protocol.openapi.yaml) and [AsyncAPI](https://github.com/open-data-fabric/open-data-fabric/blob/master/contracts/transfer/smart-transfer-protocol.asyncapi.yaml) specs |

---

## 2. ODF concepts

The [Open Data Fabric specification](https://github.com/open-data-fabric/open-data-fabric) owns
the repository model and both protocols. This page does not restate them; read these first:

| Topic | Spec / RFC |
| --- | --- |
| Repositories, aliases and references | [Repository](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/glossary.md#repository), [Aliases and References](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/datasets/identity.md#aliases-and-references) |
| Content addressability of blocks and objects | [RFC-003](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/003-content-addressability.md), [RFC-006](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/006-checkpoints-as-files.md) |
| Simple Transfer Protocol | [Simple Transfer Protocol](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/exchange/transfer-protocols.md#simple-transfer-protocol), [RFC-007](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/007-simple-transfer-protocol.md) |
| Smart Transfer Protocol | [Smart Transfer Protocol](https://github.com/open-data-fabric/open-data-fabric/blob/master/specs/exchange/transfer-protocols.md#smart-transfer-protocol), [RFC-008](https://github.com/open-data-fabric/open-data-fabric/blob/master/rfcs/008-smart-transfer-protocol.md), [OpenAPI](https://github.com/open-data-fabric/open-data-fabric/blob/master/contracts/transfer/smart-transfer-protocol.openapi.yaml), [AsyncAPI](https://github.com/open-data-fabric/open-data-fabric/blob/master/contracts/transfer/smart-transfer-protocol.asyncapi.yaml) |

---

## 3. Layers and crates

| Layer | Crate / path | Contents |
| --- | --- | --- |
| Domain types | `kamu-core` — [`sync_service.rs`](../../src/domain/core/src/services/sync_service.rs) | `SyncService`, `SyncToRequest`, `SyncFromRequest`, `SyncFromTarget`, `SyncRefRemote`, `SyncOptions`, `SyncResult`, `SyncError`, listeners and stats |
| Chain comparison | `kamu-core` — [`metadata_chain_comparator.rs`](../../src/domain/core/src/utils/metadata_chain_comparator.rs) | `MetadataChainComparator::compare_chains` → equal / ahead / behind / diverged |
| Sync service and request builder | `kamu` — [`src/infra/core/src/services/sync/`](../../src/infra/core/src/services/sync) | `SyncServiceImpl` (protocol dispatch, push to IPNS), `SyncRequestBuilder` |
| Local IPFS node | `kamu-core` — [`ipfs_service.rs`](../../src/domain/core/src/services/ipfs_service.rs); `kamu` — [`ipfs_service_impl.rs`](../../src/infra/core/src/services/ipfs_service_impl.rs) | `IpfsService` (add a dataset, find an IPNS key, resolve and publish its name), `IpfsServiceImpl`; `kamu system ipfs add` uses it directly |
| Simple protocol client | `kamu` — [`simple_transfer_protocol/`](../../src/infra/core/src/utils/simple_transfer_protocol) | `SimpleTransferProtocol` |
| Smart protocol client trait | `kamu` — [`smart_transfer_protocol.rs`](../../src/infra/core/src/utils/smart_transfer_protocol.rs) | `SmartTransferProtocolClient`, `TransferOptions` |
| Smart protocol client and server | `kamu-adapter-http` — [`src/adapter/http/src/smart_protocol/`](../../src/adapter/http/src/smart_protocol) | `WsSmartTransferProtocolClient`, `AxumServerPullProtocolInstance`, `AxumServerPushProtocolInstance`, messages, `protocol_dataset_helper` |
| Server HTTP endpoints | `kamu-adapter-http` — [`simple_protocol/handlers.rs`](../../src/adapter/http/src/simple_protocol/handlers.rs), [`http_server_dataset_router.rs`](../../src/adapter/http/src/http_server_dataset_router.rs) | `refs`, `blocks`, `data`, `checkpoints` (GET and PUT), `pull` and `push` WebSocket upgrades |
| Sync jobs | `kamu-core` — [`dataset_jobs/`](../../src/domain/core/src/dataset_jobs); `kamu` — [`sync_from_job_impl.rs`](../../src/infra/core/src/dataset_jobs/sync_from_job_impl.rs), [`sync_to_job_impl.rs`](../../src/infra/core/src/dataset_jobs/sync_to_job_impl.rs) | `SyncFromJob`, `SyncToJob`: one authorized sync of one local dataset, with no transaction held across the transfer; `SyncFromJob` also commits a pull ([§4](#4-sync-requests)) |
| Local sync writes | `kamu` — [`local_sync_writes/`](../../src/infra/core/src/utils/local_sync_writes/) | the `Seed` store and block append both protocols share |
| Appending incoming blocks | `kamu-datasets-services` — `AppendDatasetMetadataBatchUseCaseImpl`; `odf` — `MetadataChainExt::append_batch` | block validation, `HEAD` update on the smart push server |
| Push | `kamu` — [`push_dataset_use_case_impl.rs`](../../src/infra/core/src/use_cases/push_dataset_use_case_impl.rs), [`push_request_planner_impl.rs`](../../src/infra/core/src/services/push_request_planner_impl.rs); CLI [`push_command.rs`](../../src/app/cli/src/commands/push_command.rs) | `kamu push` |
| Remotes | `kamu` — [`src/infra/core/src/services/remote/`](../../src/infra/core/src/services/remote) | `RemoteRepositoryRegistryImpl`, `RemoteAliasesRegistryImpl`, `RemoteDatasetUrlResolverImpl`, `RemoteAliasResolverImpl`, `DatasetPullSourceResolverImpl` |

---

## 4. Sync requests

### Credentials and addresses

A dataset behind a URL is a `SyncRefRemote`: opened through `DatasetFactory` as an `odf::Dataset`
over the URL's storage (file, S3, HTTP, IPFS gateway), with the credentials its `RemoteAccess` names
(`RemoteCredentials`):

| `RemoteCredentials` | HTTP and the Smart protocol | S3 | `file://`, IPFS |
| --- | --- | --- | --- |
| `Node` (`get_dataset`) | the node's token for the server (`OdfServerAccessTokenResolver`) | the node's AWS credentials chain | opened |
| `Anonymous` | no `Authorization` | unsigned requests | refused |
| `HttpHeaders` | these headers, also for a `Bearer` token | refused | refused |
| `S3` | refused | its keys, or unsigned without; its endpoint and region | refused |

A credential that does not fit the URL is `UnsupportedProtocol`. `kamu pull`, `kamu push` and the
update task pass `Node`. A `SyncFrom` or `SyncTo` task passes what [its rules](task-resources.md#syncfrom) allow, and
the push task of the legacy task system only what it names ([task-system.md](task-system.md#77-push)). Header values are marked sensitive and S3 keys are `SecretString`s, so
neither shows in `Debug` output or traces. A redirect to another server, or from `https` to `http`, is
refused for requests with any header (`http_client_for`): `reqwest` drops only `Authorization`, and only
when the host or the port changes. One that stays on the server and only upgrades `http` to `https` is
followed.

A `RemoteAccess` also names the addresses it may reach (`odf::storage::RemoteAddresses`: `Any`, `Public`,
`Loopback`). Only sync tasks and push flows restrict them (`SyncTaskEndpoint`), to the public addresses that
`SyncAddressConfig` gives, or to loopback ones in E2E tests, when [their rules](task-resources.md#syncfrom) do not allow
any address; `kamu pull`, `kamu push` and the update task reach any address. A restricted HTTP client
(`http_client_for`) resolves host names through a resolver that drops refused addresses, and refuses a redirect to a
refused IP literal. Each caller checks the IP literal of the URL it requests (`RemoteAddresses::check_ip_host`): the
dataset factory for the dataset's base URL, and the Smart protocol client for every upload and download URL the server
chooses. The WebSocket host and an S3-compatible store's host are checked once before the client connects, which a DNS
change between the check and the connection can evade. A refusal is `UnsupportedProtocol`. A proxy set in the
environment resolves names itself, so the filter does not apply behind one.

### Request types

| Request | Source | Destination | Run by |
| --- | --- | --- | --- |
| `SyncToRequest` (push) | `ResolvedDataset`: a dataset of this node, and the head to push | `SyncRefRemote`: a dataset behind a URL, and the head it is expected at | `SyncToJob`: `SyncService::sync_to`, which also moves the destination's `HEAD` |
| `SyncFromRequest` (pull) | `DatasetRefRemote`: the transfer resolves and opens it | `SyncFromTarget`: `Existing { dataset, expected_head }`, or `New(DatasetAlias)` for a dataset the commit creates | `SyncFromJob`: `SyncService::sync_from`, then its commit |

A pull's destination is read from the database and its source from the network, so the two are
resolved at different steps. The destination is read as a `SyncFromTarget`, inside a transaction,
because it reads `HEAD` as `expected_head`: a detached dataset reads the storage `HEAD`, which can
lag behind the database. A dataset entry left without `HEAD` by an interrupted creation is
`Existing` with no expected head. A missing destination becomes `New` when creation is allowed and
the reference carries an alias.

- `PullLocalTarget::resolve_sync_target` reads the destination of a planned pull; it is `None` for
  an existing dataset deleted since planning, and `Existing` for a dataset to create that appeared
  since planning.
- `LocalSyncHelper::build_request` (`src/infra/core/tests/utils/`) does the same from a local
  reference, for tests; it never opens the source.
- `SyncRequestBuilder::build_sync_request(src, dst, create_dst_if_not_exists)` builds a push to a
  `DatasetRefRemote`, which `RemoteDatasetUrlResolver` resolves to a URL
  ([§9](#9-remote-repositories-and-aliases)). The source must have a `HEAD`. `SyncToJob` calls
  its two halves apart: `resolve_sync_source` in its transaction, and `resolve_sync_destination`,
  which may call the remote, after it. Each also reads the head of its side.

### Pull into a local dataset

`SyncFromJob` reads the target, transfers, then commits:

| Step | Transaction | Does |
| --- | --- | --- |
| Target | one | `PullLocalTarget::resolve_sync_target` reads `expected_head`, then `SyncFrom` is authorized on the dataset found, even one created since planning; no remote is contacted |
| Transfer | none held across it | `sync_from`: open the source, compare the chains, store a new dataset's `Seed`, copy objects, append blocks; no reference moves (`SyncFromTransfer`) |
| Commit | a new one | an existing dataset's `HEAD` moves from `expected_head` (`MetadataChain::set_ref`); a new dataset is created with `HEAD` at the new head (`CreateDatasetUseCase`, `initial_head`) |

Opening the source fails with `RepositoryNotFound` for an unknown repository,
`RemoteByIdUnsupported` for a remote named only by ID, and `DatasetNotFound` for a source without
`HEAD`.

The `Seed` of a new dataset is stored through `DatasetStorageUnitWriter` in a short transaction that
writes nothing to the database: database-backed storage only needs one to build the dataset, which
is detached before the transaction ends. Storage takes over a unit left without `HEAD` by an
earlier failed pull, so the next pull continues into it.

### Push to a remote

`SyncToJob` reads both heads before the transfer and passes them on, so an
attempt sends exactly that snapshot, however the source moves during it. The destination commits, in
no transaction of this node. Every attempt first authorizes `SyncTo` on the source. A caller that
stored the plan of an earlier attempt (`SyncToPlanPayload`) gets the push of that plan, decided by
where the remote is now:

| Remote head | The job |
| --- | --- |
| The planned source head | reports the push as done: an earlier attempt completed it |
| The planned expected head, none included | transfers the planned snapshot |
| The source's `Seed`, where the plan expected none | saves the plan again with the `Seed` as the expected head, and transfers on top of it |
| Any other | fails with `RefMoved`, also with `force` |

The `Seed` case is a first push that stopped early: the Smart protocol server creates the dataset from its `Seed` in a
transaction of its own ([§7.2](#72-push-flow)).

Unless the remote is at the planned head already, a later attempt follows the plan only while the
planned head is still under the source's `HEAD`: it is that `HEAD` or one of its ancestors. After a
reset away from it, the attempt fails with `RefMoved` and the next one plans again.

A push to IPNS publishes the dataset directory as it is stored and compares the heads itself
([§6.3](#63-ipfs)), so the heads of its request are not used.

### Runners and errors

`kamu push` and the `SyncTo` task ([task-resources.md](task-resources.md#syncto)) run `SyncToJob`. It reports a
source that the principal may not read, or that does not exist, as `SyncToJobError::SourceNotFound`, another local
refusal as `SyncToJobError::Access`, and the remote's missing dataset and refusal as `SyncError`s.

`kamu pull` ([dataset-pull.md](dataset-pull.md#62-per-job-runners)), the update task
([task-system.md](task-system.md#71-update-dataset)) and the `SyncFrom` task
([task-resources.md](task-resources.md#syncfrom)) all run `SyncFromJob`. The job reports a local refusal, of the
target or of an input that the pulled blocks activate, as `SyncFromJobError::Access`, and a refusal by the remote as
`SyncError::Access`. Listeners follow the
rule in [dataset-pull.md](dataset-pull.md#63-listeners).

### Options and results

`SyncOptions`:

| Option | Effect |
| --- | --- |
| `trust_source` | Simple protocol only: skip block validation and hash recomputation. Defaults to on for a push, whose source is local, and off for a pull |
| `create_if_not_exists` | allow creating the destination (default on) |
| `force` | accept a destination that is ahead or has diverged, and replace its history; never disables the CAS on `HEAD` |
| `dataset_visibility` | visibility of a dataset created by the sync (default private) |

`SyncResult` is `UpToDate` or `Updated { old_head, new_head, num_blocks, increment }`; `old_head:
None` means the destination was created. `increment` is the data between the two heads, read from
the chain that holds the new blocks (the destination on pull, the local source on push); when the
new head does not extend the old one, as after a forced sync over a divergence, it counts the whole
new chain.

---

## 5. Choosing a protocol

`SyncServiceImpl` dispatches on the remote URL: `sync_to_impl` on a push's destination,
`sync_from_impl` on a pull's source:

```mermaid
flowchart LR
    D{Direction} -->|pull| PS{Source URL}
    D -->|push| DS{Destination URL}
    PS -->|"odf+http(s)://"| SMP["Smart, pull flow"]
    PS -->|other| SIM["Simple"]
    DS -->|"odf+http(s)://"| SMH["Smart, push flow"]
    DS -->|"ipns://"| IPFS["IPFS add + IPNS publish"]
    DS -->|"ipfs://"| REJ(["Rejected"])
    DS -->|other| SIM
```

| Direction and remote URL | Protocol |
| --- | --- |
| push to `ipfs://` | rejected: a CID changes with every update |
| push to `ipns://<key>` | IPFS add and IPNS publish ([§6.3](#63-ipfs)) |
| pull from `odf+http(s)://` | Smart Transfer Protocol, pull flow ([§7](#7-smart-transfer-protocol)) |
| push to `odf+http(s)://` | Smart Transfer Protocol, push flow |
| anything else (`file://`, `s3://`, `http(s)://`) | Simple Transfer Protocol ([§6](#6-simple-transfer-protocol)) |

The `odf+` prefix is stripped (`odf_to_transport_protocol`) before connecting. A plain `http(s)://`
URL is therefore read with the Simple protocol, and is read-only; a registered repository is turned
into an `odf+` URL when a push target is resolved ([§9](#9-remote-repositories-and-aliases)).

---

## 6. Simple Transfer Protocol

### 6.1 Client: `SimpleTransferProtocol`

The same code serves every non-smart direction: `transfer_into_local` for a pull into a local
dataset, `push` for a file or S3 repository. Both ends are `odf::Dataset`s, so "remote" only
changes which storage the object reads and writes go to.

```mermaid
sequenceDiagram
    participant C as SimpleTransferProtocol
    participant S as Source dataset
    participant D as Destination dataset
    opt pull
        C->>S: resolve refs/head
    end
    Note over C,D: destination head: expected_head of a local target<br/>a push gets both heads with its request
    C->>S: walk blocks/{hash} via prevBlockHash
    C->>D: walk blocks for comparison
    Note over C: compare_chains: Equal → UpToDate<br/>Behind / Diverged → error unless force
    opt local destination does not exist (New)
        C->>D: store the source Seed block, no HEAD, no entry
    end
    par up to max_parallel_transfers
        C->>S: GET data/{physicalHash}, checkpoints/{physicalHash}
        C->>D: insert_stream (hash verified unless trusted)
    end
    C->>D: append blocks oldest first
    opt remote destination
        C->>D: set HEAD with CAS on the destination head
    end
```

1. **Heads and comparison.** `MetadataChainComparator::compare_chains` walks both chains and
   returns `Equal`, `LhsAhead` (the blocks to copy), `LhsBehind`, `Divergence` or
   `DifferentDatasets`. A destination with no blocks yet, such as a dataset to create, is passed as
   no chain, so the whole source chain is ahead. Without `force`, behind is `DestinationAhead` and
   divergence is `DatasetsDiverged`. With `force`, the whole source chain, `Seed` included, is
   appended onto the destination. Chains that start from `Seed`s of different dataset IDs fail with
   `DatasetIdMismatch`, `force` or not.
2. **Seed.** For a local destination to create, the source's `Seed` block is stored without
   `HEAD` or entry ([§4](#4-sync-requests)); its computed hash must equal the source's.
3. **Objects.** Every data slice and checkpoint referenced by the new blocks that the destination
   does not have yet (an earlier sync that failed later may have copied it) is streamed from the
   source's object repo to the destination's, `max_parallel_transfers` at a time (default 10,
   `SIMPLE_PROTOCOL_MAX_PARALLEL_TRANSFERS`; 0 lifts the limit). With a trusted source the
   declared hash is passed as precomputed; otherwise the local filesystem repo recomputes and
   checks it. The S3 repo requires a precomputed hash (it panics without one), so a sync into S3
   storage works only from a trusted source, and then stores the stream without checking it.
4. **Blocks.** All new blocks are appended at once. A local destination's `HEAD` is left to the
   caller's commit ([§4](#4-sync-requests)), a CAS on `expected_head`. A remote destination is
   written with `MetadataChainExt::append_batch_and_set_head`, which appends the blocks and moves
   `HEAD` by a CAS on its storage, since its `HEAD` is not a dataset reference of this node. That
   CAS is the
   storage's conditional write (`NamedObjectRepository::compare_and_set`): a conditional `PUT` on
   S3; on the local file system, a `head.lock` file created exclusively, then renamed over `head`
   (a lock left by an interrupted writer fails later pushes until it is removed). Storage without
   conditional writes re-reads the head just before an unconditional write, so a change landing in
   between is lost. A destination whose head moved since it was read fails with `RefMoved`, also
   with `force`.

Objects land before the blocks that reference them, so a failure leaves at most unreferenced
objects and blocks, never a block with a missing object. A first pull that fails before its commit
leaves a stored unit without `HEAD` ([§4](#4-sync-requests)).

### 6.2 Server: read-only endpoints

A Kamu node serves every dataset under `/{dataset}` (single-tenant) or `/{account}/{dataset}`
(multi-tenant), so any Simple protocol client can read it:

| Endpoint | Handler | Action checked |
| --- | --- | --- |
| `GET refs/{reference}` | `dataset_refs_handler` | Read |
| `GET blocks/{block_hash}` | `dataset_blocks_handler` | Read |
| `GET data/{physical_hash}`, `GET checkpoints/{physical_hash}` | `dataset_data_get_handler`, `dataset_checkpoints_get_handler` | Read |
| `PUT data/{physical_hash}`, `PUT checkpoints/{physical_hash}` | `dataset_data_put_handler`, `dataset_checkpoints_put_handler` | Write |

The `PUT` endpoints are not part of the Simple protocol: they are the upload fallback of the Smart
protocol ([§7.3](#73-object-transfer)). Each streams the body into the object repo, verifying it
against the hash in the path. Authorization is done by the router's layers ([§10](#10-authorization)).

### 6.3 IPFS

Pushing to `ipns://<key-id>` adds the local dataset directory to the local IPFS node (`ipfs add`,
ignoring `config` and `info`) and publishes the root CID under that IPNS key. The previous head is
read through the IPFS HTTP gateway only if the key resolves locally; an equal head re-publishes the
old CID to keep the IPNS record alive. Only local filesystem datasets can be added. Reading from
IPFS goes through the gateway as an HTTP Simple protocol source. Every operation on the local
node goes through `IpfsService`; `SyncServiceImpl` keeps the push logic: head comparison, `force`
and the increment.

---

## 7. Smart Transfer Protocol

The client is `WsSmartTransferProtocolClient`; the server is `AxumServerPullProtocolInstance` /
`AxumServerPushProtocolInstance`, started by `GET {dataset}/pull` and `GET {dataset}/push` WebSocket
upgrades. The client sends `x-odf-smtp-version` on the upgrade request, and the server rejects a
missing or incompatible version before upgrading. The client authenticates with the headers of the
sync's `RemoteAccess` ([§4](#4-sync-requests)), which it carries with the allowed addresses
(`RemoteRequestAccess`): for `Node`, `Authorization: Bearer` with the token
`OdfServerAccessTokenResolver` finds for the server URL (from `kamu login`). Messages are
JSON; a response that can fail is a `Result` of the success type and a typed error. Field names are
the Rust ones (snake_case), not the camelCase of the ODF AsyncAPI specification.

### 7.1 Pull flow

```mermaid
sequenceDiagram
    participant C as Client (pulling)
    participant S as Server
    participant O as Object storage
    C->>S: GET /pull (WebSocket upgrade, Read checked)
    C->>S: DatasetPullRequest { begin_after: expected_head, stop_at: None, force_update_if_diverged }
    S-->>C: TransferPlan { num_blocks, num_objects, … } or InvalidInterval
    alt num_blocks > 0
        C->>S: DatasetPullMetadataRequest
        S-->>C: blocks after begin_after as a tar.gz
        opt destination does not exist
            Note over C: store the Seed block, no HEAD, no entry
        end
        C->>S: DatasetPullObjectsTransferRequest { objects not present locally }
        S-->>C: one download URL per object (presigned, or the node's GET data/… endpoint)
        par max_parallel_transfers
            C->>O: GET object
        end
        Note over C: append blocks, no reference moves
    end
    Note over C: the caller commits: CAS on begin_after, with or without force
```

The server builds the plan from the chain interval after `begin_after` up to its head, and the
metadata batch ends at that same head even if it moves meanwhile. A `begin_after` that is not an
ancestor of the head is `InvalidInterval`; the client then reads the server's chain and compares it
with the local one, as the Simple protocol does, to report `DestinationAhead` when the local copy
is merely ahead, `DatasetsDiverged` with the uncommon block counts, or `DatasetIdMismatch`. When
the remote chain cannot be read, it reports `DatasetsDiverged` unless the IDs differ. With `force`
the server sends the whole chain instead. When the chain it receives starts with a `Seed` and the
target exists (with `force`, or without a `HEAD`), the client refuses a `Seed` of another dataset
ID (`DatasetIdMismatch`) or of another kind (`OverwriteSeedBlock`). Without `force`, a batch whose
first block does not follow the local `HEAD` is `Corrupted`: the commit compares `HEAD` only with
`begin_after`, so such a batch would otherwise replace the local history.

### 7.2 Push flow

```mermaid
sequenceDiagram
    participant C as Client (pushing)
    participant S as Server
    participant O as Object storage
    Note over C: remote head, read through the Simple protocol by SyncToJob
    C->>S: GET /push (WebSocket upgrade, logged in, Write checked if the dataset exists)
    C->>S: DatasetPushRequest { current_head, transfer_plan, force_update_if_diverged, visibility_for_created_dataset }
    S-->>C: Accepted, or InvalidHead if current_head is not the server's head
    C->>S: DatasetPushMetadataRequest { blocks as tar.gz }
    S-->>C: Accepted (or SeedBlockOverwriteRestricted)
    opt dataset does not exist on the server
        Note over S: check the Seed block's declared hash, then create the dataset from it, owner = caller, given visibility
    end
    C->>S: DatasetPushObjectsTransferRequest { objects }
    S-->>C: per object: SkipUpload (already present) or an upload URL
    par max_parallel_transfers
        C->>O: PUT object
    end
    loop while uploading
        S->>C: DatasetPushObjectsUploadProgressRequest
        C-->>S: DatasetPushObjectsUploadProgressResponse { Running }
    end
    C->>S: DatasetPushObjectsUploadProgressResponse { Complete }
    C->>S: DatasetPushComplete
    Note over S: append blocks, set HEAD (CAS),<br/>post DatasetExternallyChangedMessage
    S-->>C: DatasetPushCompleteResponse
```

`DatasetPushCompleteResponse` is `Ok(DatasetPushCompleteConfirmed)`, or an error sent as the reason
of a close with code 1013 ("try again later"): `Internal`, `UpdatedConcurrently` when the CAS on
`HEAD` fails, `ObjectsNotUploaded` when the client did not upload every file the blocks
reference, or `InaccessibleTransformInputs` when the blocks activate a transform whose inputs the
pusher may not read ([§10](#activated-transforms)). The errors carry no heads or hashes, since a
close frame reason holds at most 123 bytes; the server logs them. Progress requests carry `progress_requested: true`, so one still in flight is
skipped rather than taken for the confirmation. Peers without these messages still interoperate:

| Peer | Behaviour |
| --- | --- |
| Client without `DatasetPushCompleteResponse` | takes any JSON object, even a 1011 close reason, for a confirmation; a 1013 close is a disconnect to it, so it fails the push |
| Client with it | reads the reason of a close with 1011 or 1013 as the error |
| Server without `DatasetPushCompleteResponse` | sends a bare `{}` confirmation, which the client accepts |
| Server without `progress_requested` | sends `{}` for a progress request too, so a reply in flight stays ambiguous |
| Server without the forced-push head check | under `force`, compares against its `HEAD` at commit time |

Server-side details:

- The upgrade requires a logged-in caller. For a dataset that does not exist yet, the account in
  the URL must be the caller's; the dataset is created when the first metadata arrives.
- Blocks are held in memory from the metadata request until completion, then appended in one
  `AppendDatasetMetadataBatchUseCase` call with full validation. Without `force` the batch must
  extend `HEAD`: the commit expects the block the batch is appended to
  (`SetRefCheckRefMode::ExtendsBase`), which initiation checked against
  `current_head`. With `force` the batch may replace a divergent history, so the commit expects
  the request's `current_head` instead, or the `Seed` when the push created the dataset
  (`SetRefCheckRefMode::Explicit`). Either way a head moved after initiation fails the push with
  `UpdatedConcurrently`. A batch starting with a `Seed` into an existing dataset, with `force` or
  without a `HEAD`, is refused with `SeedBlockOverwriteRestricted` when that `Seed` has another
  dataset ID or kind (`SeedConflict`, shared with the pull client).
- While objects upload, the server asks for progress every
  `protocol.smartTransferProtocol.uploadProgressInterval` of the node configuration
  ([config reference](../../resources/config-reference.md#smarttransferprotocolconfig)).
- Completion posts `DatasetExternallyChangedMessage::smart_transfer_protocol_sync` in the commit's
  transaction, which is how flows learn about a push
  ([flow-system.md](flow-system.md#changes-made-outside-flows)).
- Each step that touches the database opens its own short transaction; no transaction spans the
  WebSocket session.

### 7.3 Object transfer

Objects never travel over the WebSocket. For each object the server asks its object repo for an
external URL (`get_external_download_url` / `get_external_upload_url`):

| Storage | URL handed out | Headers |
| --- | --- | --- |
| S3 | a presigned `GET` or `PUT` URL with an expiry | those the presigner requires |
| Local filesystem, other | the node's own `{dataset}/data/{hash}` or `{dataset}/checkpoints/{hash}` endpoint ([§6.2](#62-server-read-only-endpoints)) | the protocol version and the caller's own bearer token |

The client downloads or uploads each object to that URL, at most `max_parallel_transfers` at a
time (default: the machine's available parallelism). On pull the client verifies each object's
hash as it inserts it. On push the server's `PUT` endpoint verifies the hash; a presigned S3
upload is not re-hashed by the server.

Before the blocks are committed, the side that receives them checks that every object they
reference is present: the pull client fails with `Corrupted` when the server did not offer
one, and the push server, before its commit transaction, fails the push with `ObjectsNotUploaded`
when the client did not upload one, so `HEAD` never points at a block whose objects are missing.
The push server looks up only the objects it did not find stored when it planned the upload.

---

## 8. Push

`kamu push <dataset>…` calls `PushDatasetUseCase::execute_multi`:

1. **Authorization:** `SyncTo` on every dataset to push, which needs Read
   ([`DatasetOperationGuard`](../../src/domain/datasets/domain/src/services/dataset_operation_guard.rs),
   [§10](#10-authorization)).
2. **Plan:** `PushRequestPlanner::collect_plan` resolves each dataset's target with
   `RemoteAliasResolver::resolve_push_target` ([§9](#9-remote-repositories-and-aliases)).
3. **Sync:** one `SyncToJob` per planned dataset, all concurrently (`join_all`), with the push's
   `SyncOptions`. Each job checks `SyncTo` again and builds its sync request (source = the local
   dataset, destination = the target URL) in one transaction, then transfers with none open.
4. **Aliases:** with `add_aliases` on (the default; `--no-alias` turns it off), a push alias with
   the target URL is stored on each dataset that was pushed. A dataset whose alias cannot be
   stored is reported with an internal error, though it was pushed.

A dataset that fails a step, from authorization to the sync itself, gets an error response and the
others go on, so every dataset is reported.

`--recursive` and `--all` are accepted by the CLI but `unimplemented!` in the use case. `--to`
names the target (a URL, a `repo/name` alias, or a repository); `--force` and `--visibility` map
to `SyncOptions`.

---

## 9. Remote repositories and aliases

| Registry | Stores | Where |
| --- | --- | --- |
| `RemoteRepositoryRegistryImpl` | named repositories (`kamu repo add <name> <url>`), URL normalized to end with `/` | one YAML manifest per repository in the workspace `repos` directory |
| `RemoteAliasesRegistryImpl` | per-dataset pull and push aliases (`kamu repo alias add`) | the dataset's `info` storage |

`RemoteDatasetUrlResolverImpl` turns remote references into dataset URLs, and
`RemoteAliasResolverImpl` finds push targets. The URL resolver reads no database, so a transfer
calls it with no transaction held:

| Resolution | Rule |
| --- | --- |
| Pull URL of `repo/name` or `repo/account/name` | `odf+` repository: its URL plus the account and the name; other repositories: the repository URL joined with the alias |
| Pull URL of a URL | the URL itself, with a trailing `/` |
| Pull URL of an ID | not supported |

When a reference to an `odf+` repository names no account and the server is multi-tenant, the
account is asked from the server's `info` and `accounts/me` endpoints. `resolve_dataset_url_without_calls`
asks no server, for callers inside a transaction: it answers `None` for such a reference.

A push target is chosen in this order:

1. a `--to` URL, as given; a `--to` alias or repository names the repository;
2. without `--to`, the dataset's single push alias if it is a URL alias. A `repo/name` push alias
   is skipped, and several aliases are `AmbiguousAlias`;
3. otherwise the only configured repository. None is `EmptyRepositoryList`, several are
   `AmbiguousRepository`.

For a repository, the account and dataset name are those of the `--to` alias when it gives them.
Otherwise the account comes from the server as for a pull URL, and the name from a lookup of the
dataset ID on the server, falling back to the local name.

`DatasetPullSourceResolverImpl` owns what a pull alias means:

| Method | Answer |
| --- | --- |
| `has_pull_source` | whether the dataset has any pull alias, several included; reads the alias registry only |
| `find_pull_alias` | the dataset's single pull alias, `None` without one, `AmbiguousPullSourceError` with several; reads the alias registry only |
| `resolve_remote_source` | a `DatasetPullSource { remote_ref, url }`, the URL from `RemoteDatasetUrlResolver::resolve_dataset_url`; an unknown repository is `RepositoryNotFound`, a remote named only by ID is `ByIdUnsupported` |
| `resolve_pull_source` | both of the above for one dataset |
| `find_dataset_by_pull_alias` | the current account's dataset whose pull aliases contain a remote ref: the dataset named as the remote one first, then a scan of the account's datasets |

`kamu ingest` and setting a watermark refuse a dataset with a pull source, since its history comes
from the remote; `kamu verify` replays its transforms only when all its inputs exist locally.
`DatasetPullSource::to_sync_endpoint` gives the `SyncEndpoint` a sync task reads, without
credentials. A pull does not use the resolver for its source URL: its transfer resolves it with
`RemoteDatasetUrlResolver` ([§4](#4-sync-requests)).

How `kamu pull` uses pull aliases to decide that a dataset is synced belongs to
[dataset-pull.md](dataset-pull.md#51-resolving-each-request).

---

## 10. Authorization

| Path | Check |
| --- | --- |
| Server, every `{dataset}/…` route | `DatasetAuthorizationLayer`: **Write** for `/push` and every unsafe method (anything but `GET`, `HEAD`, `OPTIONS` and `TRACE`), **Read** otherwise |
| Server push to a new dataset | logged-in caller; the account in the path must be the caller's |
| Server push that activates a transform | Read on its inputs, for the pusher ([below](#activated-transforms)) |
| `kamu pull` sync jobs | `SyncFrom`: Write on an existing destination, for the whole plan and again in `SyncFromJob` on the destination it finds ([dataset-pull.md](dataset-pull.md#7-authorization)) |
| Pull that activates a transform | Read on its inputs, for the principal of the job ([below](#activated-transforms)) |
| `kamu push` | `SyncTo`: Read on each pushed dataset, for the whole push before planning and again in `SyncToJob`; the remote server decides about the destination |
| Update task sync jobs | `SyncFrom` in `SyncFromJob`, which always passes for `Principal::Node`, as which the task runs ([dataset-pull.md](dataset-pull.md#8-server-use)) |
| `SyncFrom` tasks | `SyncFrom` in `SyncFromJob`, for the [identity of the task](task-resources.md#whom-a-task-runs-as) |
| `SyncTo` tasks | `SyncTo` in `SyncToJob`, for the identity of the task |
| Push flow | `triggerPushFlow` needs Maintain, and checks the destination and its credentials for the caller ([flow-system.md](flow-system.md#mutations)); then as a `SyncTo` task, or in the legacy task system as the node |

On the server, `DatasetResolverLayer` resolves the dataset from the path first (optional only for
`/push`), and with `allowAnonymous=false` `AuthPolicyLayer` rejects anonymous callers before
either. `SyncService` and `SyncRequestBuilder` resolve local datasets through the plain registry and check
nothing themselves; the sync jobs own authorization.

### Activated transforms

Who may write to a derivative may not be allowed to read every dataset of the node, and later transforms run with
other rights than those of the person who wrote the query. So whoever makes a `SetTransform` the active one must be
allowed to run it: `TransformInputsAccessChecker::check_activated_transform` checks `Read` on each input for the
principal that moves `HEAD`, in the transaction of the move. The caller has authorized `Write` on the target before, so
a refusal of the target there is an internal error.

| Case | Result |
| --- | --- |
| The active transform stays the same, whatever blocks are added or dropped | not checked |
| An input the principal may not read | refused, and `HEAD` stays |
| An input the node does not have | allowed: datasets that are pushed or pulled may be derived from datasets of other nodes |

- **The refusal says that a dataset with a known ID exists on the node.** That is accepted: refusing missing inputs as well
  would break ordinary pushes and pulls.
- **Not covered:** a transform that a node without this check made active, and an input that arrives on the node later.
- **A refused first push** leaves the new dataset with its `Seed`, as any push that fails after the dataset is created.
- **Hints are followed only from the current `HEAD`:** they know only the blocks under it, so the new blocks of an
  append are read one by one. A move back to an earlier block reads only the blocks it drops; when none is a
  `SetTransform`, nothing more is read.

| Way to activate a transform | Where it is checked | A missing input |
| --- | --- | --- |
| Push | `AppendDatasetMetadataBatchUseCase` | allowed |
| Pull | `SyncFromJob`, in the transaction that moves `HEAD` or creates the dataset | allowed |
| [Reset to a block](dataset-reset.md#5-reset-to-a-block) | `ResetJob`, before its commit hook | allowed |
| Block committed through the API | `CommitDatasetEventUseCase` | refused |
| Creation from a snapshot | `CreateDatasetFromSnapshotUseCase`, before it writes anything | refused |

A snapshot's unreadable inputs are reported with its missing ones, as `MissingInputs`, under the references that the
snapshot gives them. A compaction keeps the active transform, so it checks none.

---

## 11. Committing, validation and errors

| Writer | Validation of incoming blocks | `HEAD` update |
| --- | --- | --- |
| Simple protocol, local source (push) | none, hashes not recomputed, unless `trust_source` is off | CAS on the remote head `SyncToJob` read before the transfer |
| Simple protocol, remote source (pull) | full, hashes recomputed | CAS on `expected_head`, read just before the transfer |
| Smart pull client | full | CAS on `expected_head`, read just before the transfer, with or without `force` |
| Smart push server | full | CAS on the first new block's `prevBlockHash`; with `force`, on the request's `current_head` (the `Seed` for a dataset the push created) |

Blocks are appended without moving `HEAD`, which is set once after the last one, so readers see
either the old or the new head. A local destination's `HEAD` is set by `SyncFromJob`
([§4](#4-sync-requests)), a remote Simple destination's by `append_batch_and_set_head`
([§6.1](#61-client-simpletransferprotocol)), and the smart push server's by
`AppendDatasetMetadataBatchUseCase`; IPFS publishing has no `HEAD` to set. Moving the `HEAD` of a
dataset of this node posts `DatasetReferenceMessage`; the smart push server also posts
`DatasetExternallyChangedMessage`.

The variants are in `SyncError` (`sync_service.rs`). How the notable cases arise:

- **Lost `HEAD` CAS.** `RefMoved` on every destination, with a `SyncRefMovedError` that carries
  the expected and actual heads when they are known: always for a local destination and the Simple
  protocol. The Smart push server reports the heads in `InvalidHead` when `HEAD` moved before the
  push began, and none in `DatasetPushCompleteResponse` when it moved during the commit.
- **Remote ahead on push.** A Smart-protocol push whose destination head is not in the local chain
  compares the chains the same way as a pull, so a remote that is ahead fails with
  `DestinationAhead`.
- **Server-side internal failures** reach the client as `Internal` with the generic message
  "Internal error"; the cause stays in the server log. The one exception is a failure while
  computing the pull transfer plan, whose message is forwarded as is. When the server fails in a
  phase whose reply has no `Internal` case, the client reads the close reason as an internal error
  and reports the phase it names.
- **Typed protocol errors.** `InvalidInterval` becomes a chain comparison on pull;
  `SeedBlockOverwriteRestricted` becomes `OverwriteSeedBlock` on push (on pull the client makes the
  `Seed` check itself); `RefCollision` and `NameCollision` keep their meaning.
- **Unreadable input.** A metadata batch or an object download that cannot be read fails the
  transfer, and so does a batch that unpacks to more than `MAX_UNPACKED_BATCH_SIZE`
  (`metadata_batch.rs`) or holds more blocks than its `num_blocks`. A download answered with an
  error status is `Internal`, so it is recoverable.

`SyncError::is_recoverable` says whether running the same sync again could succeed. A lost CAS
(`RefMoved`) and `Internal`, which also covers network failures, are recoverable; conflicts between
the chains, a corrupted source, denied access and errors in the request, such as an
`InvalidDestination`, are not. `CreateDatasetFailed` is recoverable for a lost CAS, an internal
failure and a `RefCollision`, where a concurrent first pull created the same dataset and the next
attempt finds it. The update task runner turns the flag into the recoverability of the failed task.

---

## 12. Testing & gotchas

### Testing

- Sync service tests: `src/infra/core/tests/tests/test_sync_service_impl.rs`; the transfer and
  commit split, first pull, forced pull, and a `HEAD` moved, a dataset deleted or a concurrent
  first pull during the transfer, on local FS and S3: `test_sync_service_local_commit.rs`; a
  remote head moved during a push: `test_sync_service_remote_ref_moved.rs`; IPNS:
  `test_sync_service_ipns_push.rs`. The credentials each `RemoteAccess` sends, over HTTP, the Smart
  protocol and S3, the refused redirects and the restricted addresses:
  `src/adapter/http/tests/tests/test_remote_access.rs`; the loopback switch of E2E tests:
  `src/app/cli/tests/tests/test_sync_address_config.rs`. `LocalSyncHelper` in `src/infra/core/tests/utils/` pulls
  through `SyncFromJob`; the races run from a `SyncListener` while the transfer is in progress.
- Hooks and stored plans of the jobs: `test_sync_from_job.rs` and `test_sync_to_job.rs` in
  `src/infra/core/tests/tests/dataset_jobs/`.
- Smart protocol tests, client against an in-process server, single- and multi-tenant, local and
  S3 storage: `src/adapter/http/tests/tests/test_protocol_dataset_helpers.rs` and the
  `tests_pull` / `tests_push` scenario directories under `src/adapter/http/tests/tests/`. The
  local FS server harness runs on `InMemoryTransactionManager`, so a failed push rolls the dataset
  repositories back as a database does (files it wrote to storage stay); the racing doubles in
  `kamu_datasets_services::testing` move `HEAD` in a transaction of their own, as a concurrent
  writer does.
- CLI and node end-to-end scenarios: `src/e2e/app/cli/repo-tests/src/test_smart_transfer_protocol.rs`,
  `commands/test_pull_command.rs`, `commands/test_repo_command.rs`. `SyncFrom` and `SyncTo` tasks
  against a second node, applied with a secret, run for an ingest flow, and run for a push flow in both task
  systems; and, on a node with a stored token for the remote, applied without `auth` by an
  administrator, who sends that token, and by a maintainer, who sends none:
  `commands/resources/test_resources_sync_tasks.rs`.

### Behaviour by design

| Area | What happens |
| --- | --- |
| Plain `http(s)://` URLs | Read-only through the Simple protocol; a push to a *registered* `http(s)` repository uses the Smart protocol ([§9](#9-remote-repositories-and-aliases)) |
| Created destination | Created by the commit, with its `HEAD` at the last transferred block; for a pull that fails before it, see [§4](#4-sync-requests) |
| Unreferenced objects | A failed or concurrent sync can leave uploaded objects that no block references |
| `force` | Replaces the destination's history, but only from the head the sync observed (a moved head fails with `RefMoved`). The Smart protocol also refuses a `Seed` of another kind; the Simple protocol only one of another dataset ID |
| Trusted local source | A push from a local dataset skips validation and hash recomputation |

---

## 13. File/crate reference map

| Concern | File |
| --- | --- |
| Sync types and errors | [`sync_service.rs`](../../src/domain/core/src/services/sync_service.rs) |
| Sync jobs, committing a pull into a local dataset | [`sync_from_job_impl.rs`](../../src/infra/core/src/dataset_jobs/sync_from_job_impl.rs), [`sync_to_job_impl.rs`](../../src/infra/core/src/dataset_jobs/sync_to_job_impl.rs) |
| `Seed` store and block append shared by both protocols | [`local_sync_writes/`](../../src/infra/core/src/utils/local_sync_writes/) |
| Protocol dispatch, push to IPNS | [`sync_service_impl.rs`](../../src/infra/core/src/services/sync/sync_service_impl.rs) |
| `odf+` URL helpers | [`url_utils.rs`](../../src/infra/core/src/utils/url_utils.rs) |
| Local IPFS node | [`ipfs_service.rs`](../../src/domain/core/src/services/ipfs_service.rs), [`ipfs_service_impl.rs`](../../src/infra/core/src/services/ipfs_service_impl.rs) |
| Sync ref resolution | [`sync_request_builder.rs`](../../src/infra/core/src/services/sync/sync_request_builder.rs) |
| Chain comparison | [`metadata_chain_comparator.rs`](../../src/domain/core/src/utils/metadata_chain_comparator.rs) |
| Simple protocol client | [`simple_transfer_protocol/`](../../src/infra/core/src/utils/simple_transfer_protocol) |
| Smart protocol client | [`ws_tungstenite_client/`](../../src/adapter/http/src/smart_protocol/ws_tungstenite_client), [`smart_transfer_protocol.rs`](../../src/infra/core/src/utils/smart_transfer_protocol.rs) |
| Smart protocol server | [`axum_server_pull_protocol.rs`](../../src/adapter/http/src/smart_protocol/axum_server_pull_protocol.rs), [`axum_server_push_protocol.rs`](../../src/adapter/http/src/smart_protocol/axum_server_push_protocol.rs) |
| Messages, phases, transfer plans, tarballs, object URLs | [`messages.rs`](../../src/adapter/http/src/smart_protocol/messages.rs), [`phases.rs`](../../src/adapter/http/src/smart_protocol/phases.rs), [`protocol_dataset_helper/`](../../src/adapter/http/src/smart_protocol/protocol_dataset_helper) |
| Server endpoints and routing | [`handlers.rs`](../../src/adapter/http/src/simple_protocol/handlers.rs), [`http_server_dataset_router.rs`](../../src/adapter/http/src/http_server_dataset_router.rs), [`dataset_authorization_layer.rs`](../../src/adapter/http/src/middleware/dataset_authorization_layer.rs) |
| Push | [`push_dataset_use_case_impl.rs`](../../src/infra/core/src/use_cases/push_dataset_use_case_impl.rs), [`push_request_planner_impl.rs`](../../src/infra/core/src/services/push_request_planner_impl.rs), [`push_command.rs`](../../src/app/cli/src/commands/push_command.rs) |
| Remote repositories, aliases, URL resolution | [`src/infra/core/src/services/remote/`](../../src/infra/core/src/services/remote) |
