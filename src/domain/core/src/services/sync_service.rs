// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::{BoxedError, InternalError};
use kamu_datasets::{CreateDatasetError, DatasetPermissionError, ResolvedDataset};
use thiserror::Error;
use url::Url;

use crate::utils::metadata_chain_comparator::CompareChainsError;
use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Service
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg_attr(feature = "testing", mockall::automock)]
#[async_trait::async_trait]
pub trait SyncService: Send + Sync {
    /// Syncs into a destination that is not a dataset of this node: a push to
    /// a remote repository or to IPFS. A pull into a local dataset is
    /// [`SyncService::sync_from`] followed by a commit, which
    /// [`crate::SyncFromJob`] runs
    async fn sync_to(
        &self,
        request: SyncToRequest,
        options: SyncOptions,
        listener: Option<Arc<dyn SyncListener>>,
    ) -> Result<SyncResult, SyncError>;

    /// Resolves and opens the remote source and writes the blocks, data and
    /// checkpoints the local dataset lacks as unreferenced objects, with no
    /// transaction held, for the caller to commit: [`crate::SyncFromJob`]
    /// moves `HEAD` or creates the dataset. The listener gets `begin` and
    /// progress, and the caller reports the outcome.
    async fn sync_from(
        &self,
        request: SyncFromRequest,
        options: SyncOptions,
        listener: Option<Arc<dyn SyncListener>>,
    ) -> Result<SyncFromTransfer, SyncError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A push of a dataset of this node into a destination outside it. The heads
/// fix what is pushed and what it replaces, however either side moves
/// meanwhile. A push to IPNS publishes the dataset as it is stored, so it reads
/// both heads itself
#[derive(Debug, Clone)]
pub struct SyncToRequest {
    pub src: ResolvedDataset,
    pub src_head: odf::Multihash,
    pub dst: SyncRefRemote,
    /// `None` for a destination without the dataset
    pub dst_head: Option<odf::Multihash>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A pull from a remote dataset into a dataset of this node. The source is
/// only a reference: the transfer resolves and opens it
#[derive(Debug, Clone)]
pub struct SyncFromRequest {
    pub src: odf::DatasetRefRemote,
    pub src_access: odf::dataset::RemoteAccess,
    pub dst: SyncFromTarget,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The local dataset a pull writes into
#[derive(Debug, Clone)]
pub enum SyncFromTarget {
    /// An existing dataset, whose `HEAD` must still be `expected_head` when
    /// the transfer is committed. Read it in a transaction: a detached
    /// dataset reads the storage `HEAD`, which may lag behind.
    /// `expected_head` is `None` for an entry left without `HEAD` by an
    /// interrupted creation
    Existing {
        dataset: ResolvedDataset,
        expected_head: Option<odf::Multihash>,
    },
    /// A dataset the commit creates
    New(odf::DatasetAlias),
}

impl SyncFromTarget {
    /// Targets an existing dataset, expecting its current `HEAD`
    pub async fn existing(dataset: ResolvedDataset) -> Result<Self, SyncError> {
        let expected_head = try_resolve_head(dataset.as_metadata_chain()).await?;

        Ok(Self::Existing {
            dataset,
            expected_head,
        })
    }

    pub fn detach_from_transaction(&self) {
        match self {
            Self::Existing { dataset, .. } => dataset.detach_from_transaction(),
            Self::New(_) => {}
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A dataset behind a URL, opened over its storage: a push destination or a
/// pull source
#[derive(Clone)]
pub struct SyncRefRemote {
    pub url: Arc<Url>,
    pub access: odf::dataset::RemoteAccess,
    pub dataset: Arc<dyn odf::Dataset>,
}

impl SyncRefRemote {
    pub fn as_internal_any_ref(&self) -> odf::DatasetRefAny {
        odf::DatasetRefAny::Url(self.url.clone())
    }
}

impl std::fmt::Debug for SyncRefRemote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncRefRemote")
            .field("url", &self.url)
            .field("access", &self.access)
            .finish_non_exhaustive()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Copy, Clone)]
pub struct SyncOptions {
    /// Whether the source of data can be assumed non-malicious to skip hash sum
    /// and other expensive checks. Defaults to `true` for a push, whose source
    /// is a local dataset, and to `false` for a pull.
    pub trust_source: Option<bool>,

    /// Whether destination dataset should be created if it does not exist
    pub create_if_not_exists: bool,

    /// Force synchronization, even if revisions have diverged
    pub force: bool,

    /// Dataset visibility, in case of initial pushing or pulling
    pub dataset_visibility: odf::DatasetVisibility,
}

impl Default for SyncOptions {
    fn default() -> Self {
        Self {
            trust_source: None,
            create_if_not_exists: true,
            force: false,
            dataset_visibility: odf::DatasetVisibility::Private,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum SyncResult {
    UpToDate,
    Updated {
        old_head: Option<odf::Multihash>,
        new_head: odf::Multihash,
        num_blocks: u64,
        /// The data between the old and the new head; the whole new chain
        /// when the new head does not extend the old one
        increment: odf::dataset::MetadataChainIncrementInterval,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What [`SyncService::sync_from`] wrote
#[derive(Debug)]
pub enum SyncFromTransfer {
    UpToDate,
    Transferred(SyncFromTransferred),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Blocks and objects written into a local dataset, not yet referenced by its
/// `HEAD`
#[derive(Debug)]
pub struct SyncFromTransferred {
    pub target: SyncFromTransferredTarget,
    pub new_head: odf::Multihash,
    pub num_blocks: u64,
    pub increment: odf::dataset::MetadataChainIncrementInterval,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub enum SyncFromTransferredTarget {
    /// The commit moves `HEAD` from `expected_head` to the new head
    Existing {
        dataset: ResolvedDataset,
        expected_head: Option<odf::Multihash>,
    },
    /// The commit creates the dataset from its stored `Seed`, with `HEAD` at
    /// the new head
    New {
        alias: odf::DatasetAlias,
        seed_block: odf::MetadataBlockTyped<odf::metadata::Seed>,
        seed_block_bytes: odf::MetadataBlockBytes,
        visibility: odf::DatasetVisibility,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Listener
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Progress of a sync. The sync service reports `begin` and the stages; the
/// pull or push ends it with `success` or `error` once the result is final,
/// after the commit for a local destination
pub trait SyncListener: Sync + Send {
    fn begin(&self) {}
    fn on_status(&self, _stage: SyncStage, _stats: &SyncStats) {}
    fn success(&self, _result: &SyncResult) {}
    fn error(&self, _error: &SyncError) {}
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum SyncStage {
    ReadMetadata,
    TransferData,
    CommitBlocks,
}

#[derive(Debug, Clone, Default)]
pub struct SyncStats {
    /// Statistics for the source party of the exchange
    pub src: SyncPartyStats,
    /// Estimated totals for the source party of the exchange
    pub src_estimated: SyncPartyStats,
    /// Statistics for the destination party of the exchange
    pub dst: SyncPartyStats,
    /// Estimated totals for the destination party of the exchange
    pub dst_estimated: SyncPartyStats,
}

#[derive(Debug, Clone, Default)]
pub struct SyncPartyStats {
    /// Number of metadata blocks read from the party
    pub metadata_blocks_read: u64,
    /// Number of metadata blocks written to the party
    pub metadata_blocks_written: u64,
    /// Number of checkpoint files read from the party
    pub checkpoints_read: u64,
    /// Number of checkpoint files written to the party
    pub checkpoints_written: u64,
    /// Number of data files read from the party
    pub data_slices_read: u64,
    /// Number of data files written to the party
    pub data_slices_written: u64,
    /// Number of data records read from the party
    pub data_records_read: u64,
    /// Number of data records written to the party
    pub data_records_written: u64,
    /// Number of bytes read from the party
    pub bytes_read: u64,
    /// Number of bytes written to the party
    pub bytes_written: u64,
}

pub struct NullSyncListener;
impl SyncListener for NullSyncListener {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A sync side's `HEAD`, `None` when it has none yet
pub async fn try_resolve_head(
    chain: &dyn odf::MetadataChain,
) -> Result<Option<odf::Multihash>, SyncError> {
    match chain.resolve_ref(&odf::BlockRef::Head).await {
        Ok(head) => Ok(Some(head)),
        Err(odf::GetRefError::NotFound(_)) => Ok(None),
        Err(odf::GetRefError::Access(e)) => Err(SyncError::Access(e)),
        Err(odf::GetRefError::Internal(e)) => Err(SyncError::Internal(e)),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait SyncMultiListener: Send + Sync {
    fn begin_sync(
        &self,
        _src: &odf::DatasetRefAny,
        _dst: &odf::DatasetRefAny,
    ) -> Option<Arc<dyn SyncListener>> {
        None
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum SyncError {
    #[error(transparent)]
    DatasetNotFound(#[from] DatasetAnyRefUnresolvedError),
    #[error(transparent)]
    RefCollision(#[from] odf::dataset::RefCollisionError),
    #[error(transparent)]
    NameCollision(#[from] NameCollisionError),
    #[error(transparent)]
    CreateDatasetFailed(#[from] CreateDatasetError),
    #[error(transparent)]
    UnsupportedProtocol(#[from] odf::dataset::UnsupportedProtocolError),
    #[error(transparent)]
    UnsupportedIpfsStorageType(#[from] UnsupportedIpfsStorageTypeError),
    #[error(transparent)]
    RemoteByIdUnsupported(#[from] RemoteDatasetByIdUnsupportedError),
    #[error(transparent)]
    InvalidDestination(#[from] InvalidSyncDestinationError),
    #[error(transparent)]
    RepositoryNotFound(
        #[from]
        #[backtrace]
        RepositoryNotFoundError,
    ),
    #[error(transparent)]
    DatasetsDiverged(#[from] DatasetsDivergedError),
    #[error(transparent)]
    DatasetIdMismatch(#[from] DatasetIdMismatchError),
    #[error(transparent)]
    DestinationAhead(#[from] DestinationAheadError),
    #[error(transparent)]
    OverwriteSeedBlock(#[from] OverwriteSeedBlockError),
    #[error(transparent)]
    Corrupted(#[from] CorruptedSourceError),
    /// The destination moved its reference after the sync read it, so nothing
    /// was committed
    #[error(transparent)]
    RefMoved(#[from] SyncRefMovedError),
    #[error(transparent)]
    Access(
        #[from]
        #[backtrace]
        odf::metadata::AccessError,
    ),
    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

impl SyncError {
    /// Whether running the same sync again could succeed. Conflicts between
    /// the chains and errors in the request fail the same way on a retry;
    /// concurrent updates and infrastructure failures, network included, may
    /// succeed on one
    pub fn is_recoverable(&self) -> bool {
        use CreateDatasetError as E;

        match self {
            // The dataset ID names the source's dataset, so a collision on it, whether storing its
            // `Seed` or creating its entry, means a concurrent transfer created that dataset first,
            // and planning again finds it
            Self::CreateDatasetFailed(e) => match e {
                E::CASFailed(_) | E::RefCollision(_) | E::Internal(_) => true,
                E::EmptyDataset | E::Access(_) | E::NameCollision(_) | E::NameTooLong(_) => false,
            },

            Self::DatasetNotFound(_)
            | Self::NameCollision(_)
            | Self::UnsupportedProtocol(_)
            | Self::UnsupportedIpfsStorageType(_)
            | Self::RemoteByIdUnsupported(_)
            | Self::InvalidDestination(_)
            | Self::RepositoryNotFound(_)
            | Self::DatasetsDiverged(_)
            | Self::DatasetIdMismatch(_)
            | Self::DestinationAhead(_)
            | Self::OverwriteSeedBlock(_)
            | Self::Corrupted(_)
            | Self::Access(_) => false,

            Self::RefCollision(_) | Self::RefMoved(_) | Self::Internal(_) => true,
        }
    }
}

#[derive(Error, Debug)]
#[error("Dataset `{alias}` already exists")]
pub struct NameCollisionError {
    pub alias: odf::DatasetAlias,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<odf::dataset::SetChainRefError> for SyncError {
    fn from(v: odf::dataset::SetChainRefError) -> Self {
        map_set_chain_ref_error(v)
    }
}

impl From<odf::dataset::RefCASError> for SyncError {
    fn from(v: odf::dataset::RefCASError) -> Self {
        Self::RefMoved(v.into())
    }
}

impl From<odf::storage::ContainsBlockError> for SyncError {
    fn from(v: odf::storage::ContainsBlockError) -> Self {
        match v {
            odf::storage::ContainsBlockError::Access(e) => Self::Access(e),
            odf::storage::ContainsBlockError::Internal(e) => Self::Internal(e),
        }
    }
}

impl From<odf::dataset::StoreDatasetError> for SyncError {
    fn from(v: odf::dataset::StoreDatasetError) -> Self {
        match v {
            odf::dataset::StoreDatasetError::RefCollision(e) => Self::RefCollision(e),
            odf::dataset::StoreDatasetError::Internal(e) => Self::Internal(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// TODO: Remove this error in favor of `odf::DatasetNotFoundError`
#[derive(Error, Clone, Eq, PartialEq, Debug)]
#[error("Dataset {dataset_ref} not found")]
pub struct DatasetAnyRefUnresolvedError {
    pub dataset_ref: odf::DatasetRefAny,
}

impl DatasetAnyRefUnresolvedError {
    pub fn new(r: impl Into<odf::DatasetRefAny>) -> Self {
        Self {
            dataset_ref: r.into(),
        }
    }
}

impl From<odf::DatasetNotFoundError> for DatasetAnyRefUnresolvedError {
    fn from(v: odf::DatasetNotFoundError) -> Self {
        Self {
            dataset_ref: v.dataset_ref.as_any_ref(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A destination this sync cannot write into, whatever the source
#[derive(Error, Clone, Eq, PartialEq, Debug)]
#[error("Cannot sync into {dst_ref}: {reason}")]
pub struct InvalidSyncDestinationError {
    pub dst_ref: odf::DatasetRefAny,
    pub reason: String,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Clone, Eq, PartialEq, Debug)]
pub struct DatasetsDivergedError {
    pub src_head: odf::Multihash,
    pub dst_head: odf::Multihash,
    pub detail: Option<DatasetsDivergedErrorDetail>,
}

impl std::fmt::Display for DatasetsDivergedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(detail) = &self.detail {
            write!(
                f,
                "Source and destination datasets have diverged and have {} and {} different \
                 blocks respectively, source head is {}, destination head is {}",
                detail.uncommon_blocks_in_src,
                detail.uncommon_blocks_in_dst,
                self.src_head,
                self.dst_head,
            )
        } else {
            write!(
                f,
                "Source and destination datasets have diverged, source head is {}, destination \
                 head is {}",
                self.src_head, self.dst_head,
            )
        }
    }
}

#[derive(Debug, Eq, PartialEq, Copy, Clone)]
pub struct DatasetsDivergedErrorDetail {
    pub uncommon_blocks_in_src: u64,
    pub uncommon_blocks_in_dst: u64,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Clone, Eq, PartialEq, Debug)]
#[error(
    "Source and destination are different datasets, source ID is {src_dataset_id}, destination ID \
     is {dst_dataset_id}"
)]
pub struct DatasetIdMismatchError {
    pub src_dataset_id: odf::DatasetID,
    pub dst_dataset_id: odf::DatasetID,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The destination's reference was not where the sync expected it when the
/// sync committed
#[derive(Error, Eq, PartialEq, Debug)]
pub struct SyncRefMovedError {
    pub block_ref: odf::BlockRef,
    /// Where the reference was expected and where it was found; known for a
    /// local destination, a Simple protocol push and a stale Smart push, but
    /// not reported by a Smart push server whose reference moved while it
    /// committed
    pub reported: Option<odf::dataset::RefCASError>,
}

impl SyncRefMovedError {
    /// A move of `block_ref` the destination did not report block hashes for
    pub fn unreported(block_ref: odf::BlockRef) -> Self {
        Self {
            block_ref,
            reported: None,
        }
    }
}

impl From<odf::dataset::RefCASError> for SyncRefMovedError {
    fn from(reported: odf::dataset::RefCASError) -> Self {
        Self {
            block_ref: reported.reference.clone(),
            reported: Some(reported),
        }
    }
}

impl std::fmt::Display for SyncRefMovedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.reported {
            Some(reported) => write!(f, "Dataset reference was moved concurrently: {reported}"),
            None => write!(
                f,
                "Dataset reference {} was moved concurrently",
                self.block_ref
            ),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Clone, Eq, PartialEq, Debug)]
#[error(
    "Destination head {dst_head} is ahead of source head {src_head} by {dst_ahead_size} blocks"
)]
pub struct DestinationAheadError {
    pub src_head: odf::Multihash,
    pub dst_head: odf::Multihash,
    pub dst_ahead_size: usize,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
#[error("Repository appears to have corrupted data: {message}")]
pub struct CorruptedSourceError {
    pub message: String,
    #[source]
    pub source: Option<BoxedError>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<DatasetPermissionError> for SyncError {
    fn from(v: DatasetPermissionError) -> Self {
        use DatasetPermissionError as E;

        match v {
            E::NotFound(e) => Self::DatasetNotFound(e.into()),
            E::Access(e) => Self::Access(e),
            E::Internal(e) => Self::Internal(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<odf::DatasetNotFoundError> for SyncError {
    fn from(v: odf::DatasetNotFoundError) -> Self {
        Self::DatasetNotFound(v.into())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<odf::DatasetRefUnresolvedError> for SyncError {
    fn from(v: odf::DatasetRefUnresolvedError) -> Self {
        match v {
            odf::DatasetRefUnresolvedError::NotFound(e) => {
                Self::DatasetNotFound(DatasetAnyRefUnresolvedError {
                    dataset_ref: e.dataset_ref.into(),
                })
            }
            odf::DatasetRefUnresolvedError::Internal(e) => Self::Internal(e),
        }
    }
}

impl From<GetRepoError> for SyncError {
    fn from(v: GetRepoError) -> Self {
        match v {
            GetRepoError::NotFound(e) => Self::RepositoryNotFound(e),
            GetRepoError::Internal(e) => Self::Internal(e),
        }
    }
}

impl From<odf::dataset::BuildDatasetError> for SyncError {
    fn from(v: odf::dataset::BuildDatasetError) -> Self {
        match v {
            odf::dataset::BuildDatasetError::UnsupportedProtocol(e) => Self::UnsupportedProtocol(e),
            odf::dataset::BuildDatasetError::Internal(e) => Self::Internal(e),
        }
    }
}

impl From<CompareChainsError> for SyncError {
    fn from(v: CompareChainsError) -> Self {
        match v {
            CompareChainsError::Corrupted(e) => Self::Corrupted(e),
            CompareChainsError::Access(e) => Self::Access(e),
            CompareChainsError::Internal(e) => Self::Internal(e),
        }
    }
}

impl From<IpfsAddError> for SyncError {
    fn from(v: IpfsAddError) -> Self {
        match v {
            IpfsAddError::UnsupportedIpfsStorageType(e) => Self::UnsupportedIpfsStorageType(e),
            IpfsAddError::Internal(e) => Self::Internal(e),
        }
    }
}

impl From<ResolveRemoteSourceError> for SyncError {
    fn from(value: ResolveRemoteSourceError) -> Self {
        match value {
            ResolveRemoteSourceError::ByIdUnsupported(e) => Self::RemoteByIdUnsupported(e),
            ResolveRemoteSourceError::RepositoryNotFound(e) => Self::RepositoryNotFound(e),
            ResolveRemoteSourceError::Internal(e) => Self::Internal(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Clone, PartialEq, Eq, Debug)]
#[error("Overwriting dataset id or type is restricted")]
pub struct OverwriteSeedBlockError {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use internal_error::ErrorIntoInternal;
    use kamu_datasets::{
        DatasetEntryNameCollisionError,
        DatasetNameTooLongError,
        DatasetReferenceCASError,
    };

    use super::*;

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    #[test]
    fn test_sync_error_recoverability() {
        let fixtures = SyncErrorFixtures;
        let cases = [
            (SyncError::Internal("connection reset".int_err()), true),
            (
                SyncError::RefMoved(
                    odf::dataset::RefCASError {
                        reference: odf::BlockRef::Head,
                        expected: Some(fixtures.head(b"expected")),
                        actual: Some(fixtures.head(b"actual")),
                    }
                    .into(),
                ),
                true,
            ),
            (
                SyncError::RefMoved(SyncRefMovedError::unreported(odf::BlockRef::Head)),
                true,
            ),
            (
                SyncError::DatasetsDiverged(DatasetsDivergedError {
                    src_head: fixtures.head(b"src"),
                    dst_head: fixtures.head(b"dst"),
                    detail: None,
                }),
                false,
            ),
            (
                SyncError::DestinationAhead(DestinationAheadError {
                    src_head: fixtures.head(b"src"),
                    dst_head: fixtures.head(b"dst"),
                    dst_ahead_size: 1,
                }),
                false,
            ),
            (
                SyncError::CreateDatasetFailed(CreateDatasetError::Internal(
                    "storage unavailable".int_err(),
                )),
                true,
            ),
            (
                SyncError::CreateDatasetFailed(CreateDatasetError::NameCollision(
                    DatasetEntryNameCollisionError::new(
                        odf::ResourceOwnerHandle::new_user_seeded("kamu"),
                        fixtures.alias().dataset_name,
                    ),
                )),
                false,
            ),
            (
                SyncError::CreateDatasetFailed(CreateDatasetError::CASFailed(Box::new(
                    DatasetReferenceCASError {
                        dataset_id: fixtures.dataset_id(b"foo"),
                        block_ref: odf::BlockRef::Head,
                        expected_prev_block_hash: None,
                        actual_prev_block_hash: Some(fixtures.head(b"actual")),
                    },
                ))),
                true,
            ),
            (
                SyncError::CreateDatasetFailed(CreateDatasetError::EmptyDataset),
                false,
            ),
            (
                SyncError::CreateDatasetFailed(CreateDatasetError::NameTooLong(
                    DatasetNameTooLongError {
                        actual: 129,
                        max: 128,
                    },
                )),
                false,
            ),
            (
                SyncError::CreateDatasetFailed(CreateDatasetError::Access(fixtures.access_error())),
                false,
            ),
            (
                SyncError::CreateDatasetFailed(CreateDatasetError::RefCollision(
                    odf::dataset::RefCollisionError {
                        id: fixtures.dataset_id(b"foo"),
                    },
                )),
                true,
            ),
            (
                SyncError::DatasetNotFound(DatasetAnyRefUnresolvedError::new(
                    fixtures.alias().as_any_ref(),
                )),
                false,
            ),
            (
                SyncError::RefCollision(odf::dataset::RefCollisionError {
                    id: fixtures.dataset_id(b"foo"),
                }),
                true,
            ),
            (
                SyncError::NameCollision(NameCollisionError {
                    alias: fixtures.alias(),
                }),
                false,
            ),
            (
                SyncError::UnsupportedProtocol(odf::dataset::UnsupportedProtocolError {
                    message: None,
                    url: fixtures.url(),
                }),
                false,
            ),
            (
                SyncError::UnsupportedIpfsStorageType(UnsupportedIpfsStorageTypeError {
                    url: fixtures.url(),
                }),
                false,
            ),
            (
                SyncError::RemoteByIdUnsupported(RemoteDatasetByIdUnsupportedError {
                    remote_ref: odf::DatasetRefRemote::ID(None, fixtures.dataset_id(b"foo")),
                }),
                false,
            ),
            (
                SyncError::InvalidDestination(InvalidSyncDestinationError {
                    dst_ref: fixtures.alias().as_any_ref(),
                    reason: "it is a local dataset".to_owned(),
                }),
                false,
            ),
            (
                SyncError::RepositoryNotFound(RepositoryNotFoundError {
                    repo_name: odf::RepoName::new_unchecked("missing"),
                }),
                false,
            ),
            (
                SyncError::DatasetIdMismatch(DatasetIdMismatchError {
                    src_dataset_id: fixtures.dataset_id(b"src"),
                    dst_dataset_id: fixtures.dataset_id(b"dst"),
                }),
                false,
            ),
            (
                SyncError::OverwriteSeedBlock(OverwriteSeedBlockError {}),
                false,
            ),
            (
                SyncError::Corrupted(CorruptedSourceError {
                    message: "Source metadata chain is broken".to_owned(),
                    source: None,
                }),
                false,
            ),
            (SyncError::Access(fixtures.access_error()), false),
        ];

        for (error, recoverable) in cases {
            assert_eq!(error.is_recoverable(), recoverable, "{error:?}");
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    struct SyncErrorFixtures;

    impl SyncErrorFixtures {
        fn head(&self, seed: &[u8]) -> odf::Multihash {
            odf::Multihash::from_digest_sha3_256(seed)
        }

        fn alias(&self) -> odf::DatasetAlias {
            odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("foo"))
        }

        fn dataset_id(&self, seed: &[u8]) -> odf::DatasetID {
            odf::DatasetID::new_seeded_ed25519(seed)
        }

        fn url(&self) -> Url {
            Url::parse("ipfs://example").unwrap()
        }

        fn access_error(&self) -> odf::AccessError {
            odf::AccessError::Unauthorized("denied".into())
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
