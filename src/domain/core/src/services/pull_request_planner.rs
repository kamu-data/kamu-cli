// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::sync::Arc;

use ::serde::{Deserialize, Serialize};
use internal_error::InternalError;
use kamu_datasets::{
    DatasetOperation,
    DatasetOperationRequest,
    DatasetPermissionError,
    DatasetRegistry,
    DatasetRegistryExt,
};
use thiserror::Error;

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Service
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait PullRequestPlanner: Send + Sync {
    async fn build_pull_plan(
        &self,
        request: PullRequest,
        options: &PullOptions,
        tenancy_config: TenancyConfig,
    ) -> Result<PullPlanIterationJob, PullError>;

    // This function descends down the dependency tree of datasets (starting with
    // provided references) assigning depth index to every dataset in the
    // graph(s). Datasets that share the same depth level are independent and
    // can be pulled in parallel.
    async fn build_pull_multi_plan(
        &self,
        requests: &[PullRequest],
        options: &PullOptions,
        tenancy_config: TenancyConfig,
    ) -> PullPlan;

    async fn build_pull_plan_all_owner_datasets(
        &self,
        options: &PullOptions,
        tenancy_config: TenancyConfig,
    ) -> Result<PullPlan, InternalError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A plan for several pulls: iterations to run in order, or the responses of
/// the requests that could not be planned
#[derive(Debug, Default)]
pub struct PullPlan {
    pub iterations: Vec<PullPlanIteration>,
    pub errors: Vec<PullResponse>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct PullPlanIteration {
    pub depth: i32,
    pub jobs: Vec<PullPlanIterationJob>,
}

#[derive(Debug)]
pub enum PullPlanIterationJob {
    Ingest(PullIngestItem),
    Transform(PullTransformItem),
    Sync(PullSyncItem),
}

impl PullPlanIterationJob {
    /// The dataset the job updates. `None` for a sync into a dataset that
    /// does not exist yet.
    pub fn existing_target(&self) -> Option<&odf::DatasetHandle> {
        match self {
            Self::Ingest(pii) => Some(&pii.target),
            Self::Transform(pti) => Some(&pti.target),
            Self::Sync(psi) => match &psi.local_target {
                PullLocalTarget::Existing(hdl) => Some(hdl),
                PullLocalTarget::ToCreate(_) => None,
            },
        }
    }

    /// What running the job does to its target, for authorization. `None`
    /// for a sync into a dataset that does not exist yet.
    pub fn as_operation_request(&self) -> Option<DatasetOperationRequest> {
        let target = self.existing_target()?.clone();
        let operation = match self {
            Self::Ingest(_) => DatasetOperation::PollingIngest,
            Self::Transform(pti) => DatasetOperation::Transform {
                inputs: pti.input_handles.clone(),
            },
            Self::Sync(_) => DatasetOperation::SyncFrom,
        };
        Some(DatasetOperationRequest::new(target, operation))
    }

    /// The request that named the job's target. `None` for a dependency a
    /// recursive pull added.
    pub fn original_pull_request(&self) -> Option<&PullRequest> {
        match self {
            Self::Ingest(pii) => pii.maybe_original_request.as_ref(),
            Self::Transform(pti) => pti.maybe_original_request.as_ref(),
            Self::Sync(psi) => psi.maybe_original_request.as_ref(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A root dataset to ingest. The ingest itself is planned when the job runs.
#[derive(Debug)]
pub struct PullIngestItem {
    pub target: odf::DatasetHandle,
    pub maybe_original_request: Option<PullRequest>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A derivative to transform. The transform itself is planned when the job
/// runs, in the transaction that elaborates it.
#[derive(Debug)]
pub struct PullTransformItem {
    pub target: odf::DatasetHandle,
    pub maybe_original_request: Option<PullRequest>,
    /// Inputs of the transform, which the pull reads
    pub input_handles: Vec<odf::DatasetHandle>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A dataset to sync from a remote source. Planning reads no remote and no
/// `HEAD`: the job reads the target's `HEAD` when it runs, and the transfer
/// resolves and opens the source.
#[derive(Debug)]
pub struct PullSyncItem {
    pub local_target: PullLocalTarget,
    pub remote_ref: odf::DatasetRefRemote,
    pub maybe_original_request: Option<PullRequest>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PullLocalTarget {
    Existing(odf::DatasetHandle),
    ToCreate(odf::DatasetAlias),
}

impl PullLocalTarget {
    pub fn existing(hdl: odf::DatasetHandle) -> Self {
        Self::Existing(hdl)
    }

    pub fn to_create(alias: odf::DatasetAlias) -> Self {
        Self::ToCreate(alias)
    }

    pub fn alias(&self) -> odf::DatasetAlias {
        match self {
            Self::Existing(hdl) => hdl.alias().into(),
            Self::ToCreate(alias) => alias.clone(),
        }
    }

    pub fn as_local_ref(&self) -> odf::DatasetRef {
        match self {
            Self::Existing(hdl) => hdl.as_local_ref(),
            Self::ToCreate(alias) => alias.as_local_ref(),
        }
    }

    /// The sync target as it is now, with the `HEAD` the commit will expect.
    /// Reads `HEAD`, so call it inside a transaction. A dataset to create that
    /// appeared since planning is synced as an existing one. `None` when an
    /// existing dataset was deleted since planning
    pub async fn resolve_sync_target(
        &self,
        dataset_registry: &dyn DatasetRegistry,
    ) -> Result<Option<SyncFromTarget>, SyncError> {
        let (local_ref, new_target) = match self {
            Self::Existing(hdl) => (hdl.did.as_local_ref(), None),
            Self::ToCreate(alias) => (alias.as_local_ref(), Some(alias)),
        };

        match dataset_registry.try_get_dataset_by_ref(&local_ref).await? {
            Some(dataset) => Ok(Some(SyncFromTarget::existing(dataset).await?)),
            None => Ok(new_target.map(|alias| SyncFromTarget::New(alias.clone()))),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PullRequest {
    Local(odf::DatasetRef),
    Remote(PullRequestRemote),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequestRemote {
    pub remote_ref: odf::DatasetRefRemote,
    pub maybe_local_alias: Option<odf::DatasetAlias>,
}

impl PullRequest {
    pub fn local(dataset_ref: odf::DatasetRef) -> Self {
        Self::Local(dataset_ref)
    }

    pub fn remote(
        remote_ref: odf::DatasetRefRemote,
        maybe_local_alias: Option<odf::DatasetAlias>,
    ) -> Self {
        Self::Remote(PullRequestRemote {
            remote_ref,
            maybe_local_alias,
        })
    }

    pub fn from_any_ref(
        dataset_ref: &odf::DatasetRefAny,
        is_repo: impl Fn(&odf::RepoName) -> bool,
    ) -> Self {
        // Single-tenant workspace => treat all repo-like references as repos.
        // Multi-tenant workspace => treat all repo-like references as accounts, use
        // repo:// for repos
        match dataset_ref.as_local_ref(is_repo) {
            Ok(local_ref) => Self::local(local_ref),
            Err(remote_ref) => Self::remote(remote_ref, None),
        }
    }

    pub fn local_ref(&self) -> Option<Cow<'_, odf::DatasetRef>> {
        match self {
            PullRequest::Local(local_ref) => Some(Cow::Borrowed(local_ref)),
            PullRequest::Remote(remote) => remote
                .maybe_local_alias
                .as_ref()
                .map(|alias| Cow::Owned(alias.as_local_ref())),
        }
    }

    pub fn remote_ref(&self) -> Option<&odf::DatasetRefRemote> {
        match self {
            PullRequest::Local(_) => None,
            PullRequest::Remote(remote) => Some(&remote.remote_ref),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct PullResponse {
    /// Parameters passed into the call. Empty for datasets that were pulled as
    /// recursive dependencies.
    pub maybe_original_request: Option<PullRequest>,
    /// Local dataset handle, if resolved
    pub maybe_local_ref: Option<odf::DatasetRef>,
    /// Destination reference, if resolved
    pub maybe_remote_ref: Option<odf::DatasetRefRemote>,
    /// Result of the pull operation
    pub result: Result<PullResult, PullError>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct PullOptions {
    /// Pull all dataset dependencies recursively in depth-first order
    pub recursive: bool,
    /// Whether the datasets pulled from remotes should be permanently
    /// associated with them
    pub add_aliases: bool,
    /// Ingest-specific options
    pub ingest_options: PollingIngestOptions,
    /// Repeat polling ingest while the source reports more data
    pub exhaust_sources: bool,
    /// Sync-specific options,
    pub sync_options: SyncOptions,
    /// Transform-specific options,
    pub transform_options: TransformOptions,
}

impl Default for PullOptions {
    fn default() -> Self {
        Self {
            recursive: false,
            add_aliases: true,
            ingest_options: PollingIngestOptions::default(),
            exhaust_sources: false,
            sync_options: SyncOptions::default(),
            transform_options: TransformOptions::default(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait PullListener: Send + Sync {
    fn get_ingest_listener(self: Arc<Self>) -> Option<Arc<dyn PollingIngestListener>>;
    fn get_transform_listener(self: Arc<Self>) -> Option<Arc<dyn TransformListener>>;
    fn get_sync_listener(self: Arc<Self>) -> Option<Arc<dyn SyncListener>>;
}

pub trait PullMultiListener: Send + Sync {
    fn get_ingest_listener(self: Arc<Self>) -> Option<Arc<dyn PollingIngestMultiListener>>;
    fn get_transform_listener(self: Arc<Self>) -> Option<Arc<dyn TransformMultiListener>>;
    fn get_sync_listener(self: Arc<Self>) -> Option<Arc<dyn SyncMultiListener>>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum PullResult {
    UpToDate(PullResultUpToDate),
    Updated {
        old_head: Option<odf::Multihash>,
        new_head: odf::Multihash,
        has_more: bool,
    },
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum PullResultUpToDate {
    PollingIngest(PollingIngestResultUpToDate),
    PushIngest(PushIngestResultUpToDate),
    Transform,
    Sync,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct PollingIngestResultUpToDate {
    pub uncacheable: bool,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct PushIngestResultUpToDate {
    pub uncacheable: bool,
}

impl From<PollingIngestResult> for PullResult {
    fn from(other: PollingIngestResult) -> Self {
        match other {
            PollingIngestResult::UpToDate { uncacheable, .. } => PullResult::UpToDate(
                PullResultUpToDate::PollingIngest(PollingIngestResultUpToDate { uncacheable }),
            ),
            PollingIngestResult::Updated {
                old_head,
                new_head,
                has_more,
                ..
            } => PullResult::Updated {
                old_head: Some(old_head),
                new_head,
                has_more,
            },
        }
    }
}

impl From<TransformResult> for PullResult {
    fn from(other: TransformResult) -> Self {
        match other {
            TransformResult::UpToDate => PullResult::UpToDate(PullResultUpToDate::Transform),
            TransformResult::Updated {
                old_head, new_head, ..
            } => PullResult::Updated {
                old_head: Some(old_head),
                new_head,
                has_more: false,
            },
        }
    }
}

impl From<SyncResult> for PullResult {
    fn from(other: SyncResult) -> Self {
        match other {
            SyncResult::UpToDate => PullResult::UpToDate(PullResultUpToDate::Sync),
            SyncResult::Updated {
                old_head, new_head, ..
            } => PullResult::Updated {
                old_head,
                new_head,
                has_more: false,
            },
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum PullError {
    #[error(transparent)]
    NotFound(
        #[from]
        #[backtrace]
        odf::DatasetNotFoundError,
    ),

    #[error(transparent)]
    AmbiguousSource(#[from] AmbiguousPullSourceError),

    #[error("The dataset was previously saved via '{0}' alias")]
    SaveUnderDifferentAlias(String),

    #[error("Dataset does not exist and auto-create is switched off")]
    AutoCreateDisabled,

    #[error(transparent)]
    CannotInferLocalName(#[from] CannotInferLocalNameError),

    #[error(transparent)]
    ScanMetadata(
        #[from]
        #[backtrace]
        ScanMetadataError,
    ),

    #[error(transparent)]
    PollingIngestError(
        #[from]
        #[backtrace]
        PollingIngestError,
    ),

    #[error(transparent)]
    IngestStopped(Box<IngestStoppedError>),

    #[error(transparent)]
    TransformError(
        #[from]
        #[backtrace]
        TransformError,
    ),

    #[error(transparent)]
    TransformStopped(Box<TransformStoppedError>),

    #[error(transparent)]
    SyncError(
        #[from]
        #[backtrace]
        SyncError,
    ),

    /// Another writer moved the dataset's reference while the dataset was
    /// updated, so the update was not committed
    #[error("Dataset reference was moved concurrently: {0}")]
    RefMoved(odf::dataset::RefCASError),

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

impl PullError {
    /// Whether pulling the same dataset again could succeed. A missing
    /// dataset, a request or alias the pull cannot act on, and denied access
    /// fail the same way on a retry; a moved `HEAD` and infrastructure
    /// failures may succeed on one. Ingest, transform and sync errors are
    /// classified by their own operation.
    pub fn is_recoverable(&self) -> bool {
        match self {
            Self::NotFound(_)
            | Self::AmbiguousSource(_)
            | Self::SaveUnderDifferentAlias(_)
            | Self::AutoCreateDisabled
            | Self::CannotInferLocalName(_)
            | Self::Access(_) => false,

            Self::ScanMetadata(e) => e.is_recoverable(),
            Self::PollingIngestError(e) => e.is_recoverable(),
            Self::IngestStopped(e) => e.source.is_recoverable(),
            Self::TransformError(e) => e.is_recoverable(),
            Self::TransformStopped(e) => e.source.is_recoverable(),
            Self::SyncError(e) => e.is_recoverable(),

            Self::RefMoved(_) | Self::Internal(_) => true,
        }
    }
}

impl From<DatasetPermissionError> for PullError {
    fn from(value: DatasetPermissionError) -> Self {
        value.into_error()
    }
}

impl From<ResolveDatasetUpdateKindError> for PullError {
    fn from(value: ResolveDatasetUpdateKindError) -> Self {
        match value {
            ResolveDatasetUpdateKindError::AmbiguousSource(e) => Self::AmbiguousSource(e),
            ResolveDatasetUpdateKindError::Internal(e) => Self::Internal(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A remote dataset is pulled without a local name, and its reference gives
/// none
#[derive(Debug, Error)]
#[error(
    "Unable to infer a local name from {remote_ref}, please specify the destination explicitly"
)]
pub struct CannotInferLocalNameError {
    pub remote_ref: odf::DatasetRefRemote,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A polling ingest iteration failed after earlier iterations of the same pull
/// had already committed. `HEAD` stays at `new_head`.
#[derive(Debug, Error)]
#[error(
    "Ingested {} block(s) with {} record(s) before failing: {source}",
    increment.num_blocks,
    increment.num_records
)]
pub struct IngestStoppedError {
    pub old_head: odf::Multihash,
    pub new_head: odf::Multihash,
    pub increment: odf::dataset::MetadataChainIncrementInterval,
    pub source: PullError,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The transform failed after the derivative was reset to metadata because an
/// input diverged. The reset is committed: `HEAD` stays at `new_head`.
#[derive(Debug, Error)]
#[error("Reset the dataset to metadata, then failed: {source}")]
pub struct TransformStoppedError {
    pub old_head: odf::Multihash,
    pub new_head: odf::Multihash,
    pub source: PullError,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use internal_error::ErrorIntoInternal;

    use super::*;

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    #[test]
    fn test_pull_error_is_recoverable() {
        let fixtures = PullErrorFixtures;
        let cases = [
            (
                PullError::NotFound(odf::DatasetNotFoundError {
                    dataset_ref: odf::DatasetID::new_seeded_ed25519(b"foo").as_local_ref(),
                }),
                false,
            ),
            (PullError::AmbiguousSource(AmbiguousPullSourceError), false),
            (PullError::AutoCreateDisabled, false),
            (PullError::SaveUnderDifferentAlias("foo".to_string()), false),
            (
                PullError::CannotInferLocalName(CannotInferLocalNameError {
                    remote_ref: "odf+http://example.com/foo".parse().unwrap(),
                }),
                false,
            ),
            (
                PullError::Access(odf::metadata::AccessError::ReadOnly(None)),
                false,
            ),
            (
                PullError::ScanMetadata(ScanMetadataError::SourceNotFound(
                    SourceNotFoundError::new(None::<String>, "no source"),
                )),
                false,
            ),
            (
                PullError::ScanMetadata(ScanMetadataError::HeadNotFound(
                    odf::storage::BlockNotFoundError {
                        hash: odf::Multihash::from_digest_sha3_256(b"head"),
                    },
                )),
                true,
            ),
            (
                PullError::ScanMetadata(ScanMetadataError::Internal(
                    "storage unavailable".int_err(),
                )),
                true,
            ),
            (
                PullError::PollingIngestError(PollingIngestError::ParameterNotFound(
                    IngestParameterNotFound::new("API_KEY"),
                )),
                false,
            ),
            (
                PullError::PollingIngestError(PollingIngestError::Internal(
                    "storage unavailable".int_err(),
                )),
                true,
            ),
            (
                PullError::TransformError(TransformError::Plan(
                    TransformPlanError::TransformNotDefined(TransformNotDefinedError {}),
                )),
                false,
            ),
            (
                PullError::TransformError(TransformError::Plan(TransformPlanError::Internal(
                    "storage unavailable".int_err(),
                ))),
                true,
            ),
            (
                PullError::SyncError(SyncError::RefMoved(fixtures.ref_moved().into())),
                true,
            ),
            (PullError::RefMoved(fixtures.ref_moved()), true),
            (
                fixtures.ingest_stopped_by(PullError::RefMoved(fixtures.ref_moved())),
                true,
            ),
            (
                fixtures.ingest_stopped_by(PullError::AutoCreateDisabled),
                false,
            ),
            (
                fixtures.transform_stopped_by(PullError::RefMoved(fixtures.ref_moved())),
                true,
            ),
            (PullError::Internal("storage unavailable".int_err()), true),
        ];

        for (error, recoverable) in cases {
            assert_eq!(error.is_recoverable(), recoverable, "{error:?}");
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    struct PullErrorFixtures;

    impl PullErrorFixtures {
        fn ref_moved(&self) -> odf::dataset::RefCASError {
            odf::dataset::RefCASError {
                reference: odf::BlockRef::Head,
                expected: Some(odf::Multihash::from_digest_sha3_256(b"expected")),
                actual: Some(odf::Multihash::from_digest_sha3_256(b"actual")),
            }
        }

        fn ingest_stopped_by(&self, source: PullError) -> PullError {
            PullError::IngestStopped(Box::new(IngestStoppedError {
                old_head: odf::Multihash::from_digest_sha3_256(b"old"),
                new_head: odf::Multihash::from_digest_sha3_256(b"new"),
                increment: odf::dataset::MetadataChainIncrementInterval::default(),
                source,
            }))
        }

        fn transform_stopped_by(&self, source: PullError) -> PullError {
            PullError::TransformStopped(Box::new(TransformStoppedError {
                old_head: odf::Multihash::from_digest_sha3_256(b"old"),
                new_head: odf::Multihash::from_digest_sha3_256(b"new"),
                source,
            }))
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
