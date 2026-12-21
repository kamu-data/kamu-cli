// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Display;
use std::sync::Arc;

use internal_error::{ErrorIntoInternal, InternalError};
use kamu_datasets::{DatasetPermissionError, ResolvedDataset};
use thiserror::Error;

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Service
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait VerificationService: Send + Sync {
    /// Verifies as planned. Reads only storage, so it needs no transaction
    async fn verify(
        &self,
        plan: VerificationPlan,
        listener: Option<Arc<dyn VerificationListener>>,
    ) -> VerificationResult;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// DTOs
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug)]
pub struct VerificationRequest<TTarget> {
    pub target: TTarget,
    pub block_range: (Option<odf::Multihash>, Option<odf::Multihash>),
    pub options: VerificationOptions,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a verification checks, read in a transaction and detached from it
#[derive(Debug)]
pub struct VerificationPlan {
    pub request: VerificationRequest<ResolvedDataset>,
    /// The end of the verified block range
    pub head: odf::Multihash,
    /// The transforms to replay, when the request asks for it and the target
    /// is a derivative. A replay that could not be planned fails the
    /// verification after the integrity checks, which explain a damaged chain
    /// better
    pub maybe_replay: Option<Result<VerifyTransformOperation, VerifyTransformPlanError>>,
}

impl VerificationPlan {
    /// Reads what verifying `request` needs, in the caller's transaction: pins
    /// the end of the block range to the current `HEAD`, which storage may
    /// not reflect yet, and plans the transform replay of a derivative. The
    /// plan comes back detached from the transaction
    pub async fn build(
        mut request: VerificationRequest<ResolvedDataset>,
        transform_planner: &dyn TransformPlanner,
    ) -> Result<Self, VerificationError> {
        let head = Self::pin_head(&mut request).await?;

        let maybe_replay = if Self::replays_transforms(&request) {
            Some(
                transform_planner
                    .build_transform_verification_plan(
                        request.target.clone(),
                        request.block_range.clone(),
                    )
                    .await,
            )
        } else {
            None
        };

        Ok(Self::detached(request, head, maybe_replay))
    }

    /// A plan whose replay could not be planned, so that verifying it runs the
    /// integrity checks before failing with `error`
    pub async fn with_unplanned_replay(
        mut request: VerificationRequest<ResolvedDataset>,
        error: VerifyTransformPlanError,
    ) -> Result<Self, VerificationError> {
        let head = Self::pin_head(&mut request).await?;
        Ok(Self::detached(request, head, Some(Err(error))))
    }

    /// Whether verifying `request` replays the transforms of its target
    pub fn replays_transforms(request: &VerificationRequest<ResolvedDataset>) -> bool {
        request.options.replay_transformations
            && request.target.get_kind() == odf::DatasetKind::Derivative
    }

    async fn pin_head(
        request: &mut VerificationRequest<ResolvedDataset>,
    ) -> Result<odf::Multihash, VerificationError> {
        if let Some(head) = &request.block_range.1 {
            return Ok(head.clone());
        }
        let head = request
            .target
            .as_metadata_chain()
            .resolve_ref(&odf::BlockRef::Head)
            .await?;
        request.block_range.1 = Some(head.clone());
        Ok(head)
    }

    fn detached(
        request: VerificationRequest<ResolvedDataset>,
        head: odf::Multihash,
        maybe_replay: Option<Result<VerifyTransformOperation, VerifyTransformPlanError>>,
    ) -> Self {
        request.target.detach_from_transaction();
        if let Some(Ok(replay)) = &maybe_replay {
            replay.datasets_map.detach_from_transaction();
        }
        Self {
            request,
            head,
            maybe_replay,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct VerificationResult {
    /// Handle of the dataset, if were able to resolve the requested reference
    pub dataset_handle: Option<odf::DatasetHandle>,
    pub outcome: Result<VerifiedChain, VerificationError>,
}

/// What a successful verification covered
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedChain {
    /// The end of the verified block range
    pub head: odf::Multihash,
    /// Whether transforms were replayed. False for a root, which has none, and
    /// for a derivative whose transform never ran
    pub replayed_transforms: bool,
}

impl VerificationResult {
    pub fn err(dataset_handle: odf::DatasetHandle, e: impl Into<VerificationError>) -> Self {
        Self {
            dataset_handle: Some(dataset_handle),
            outcome: Err(e.into()),
        }
    }

    pub fn err_no_handle(e: impl Into<VerificationError>) -> Self {
        Self {
            dataset_handle: None,
            outcome: Err(e.into()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct VerificationOptions {
    pub check_integrity: bool,
    pub check_logical_hashes: bool,
    pub replay_transformations: bool,
}

impl Default for VerificationOptions {
    fn default() -> Self {
        Self {
            check_integrity: true,
            check_logical_hashes: true,
            replay_transformations: true,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Listeners
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationPhase {
    DataIntegrity,
    ReplayTransform,
    MetadataIntegrity,
}

// The call pattern is:
//   begin()
//     begin_phase(MetadataIntegrity)
//     end_phase(MetadataIntegrity)
//     begin_phase(DataIntegrity)
//       begin_block()
//       end_block()
//       ...
//     end_phase(DataIntegrity)
//     begin_phase(ReplayTransform)
//       begin_block()
//         get_transform_listener()
//       end_block()
//       ...
//     end_phase(ReplayTransform)
//   success()
pub trait VerificationListener: Send + Sync {
    fn begin(&self) {}
    fn success(&self, _result: &VerificationResult) {}
    fn error(&self, _error: &VerificationError) {}
    fn transform_error(&self, _error: &VerifyTransformExecuteError) {}

    fn begin_phase(&self, _phase: VerificationPhase) {}
    fn end_phase(&self, _phase: VerificationPhase) {}

    fn begin_block(
        &self,
        _block_hash: &odf::Multihash,
        _block_index: usize,
        _num_blocks: usize,
        _phase: VerificationPhase,
    ) {
    }
    fn end_block(
        &self,
        _block_hash: &odf::Multihash,
        _block_index: usize,
        _num_blocks: usize,
        _phase: VerificationPhase,
    ) {
    }

    fn get_transform_listener(self: Arc<Self>) -> Option<Arc<dyn TransformListener>> {
        None
    }
}

pub struct NullVerificationListener;
impl VerificationListener for NullVerificationListener {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait VerificationMultiListener: Send + Sync {
    fn begin_verify(&self, _dataset: &odf::DatasetHandle) -> Option<Arc<dyn VerificationListener>> {
        None
    }
}

pub struct NullVerificationMultiListener;
impl VerificationMultiListener for NullVerificationMultiListener {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum VerificationError {
    #[error(transparent)]
    DatasetNotFound(
        #[from]
        #[backtrace]
        odf::DatasetNotFoundError,
    ),
    #[error(transparent)]
    RefNotFound(
        #[from]
        #[backtrace]
        odf::storage::RefNotFoundError,
    ),
    #[error(transparent)]
    BlockNotFound(
        #[from]
        #[backtrace]
        odf::storage::BlockNotFoundError,
    ),
    #[error(transparent)]
    BlockVersion(
        #[from]
        #[backtrace]
        odf::storage::BlockVersionError,
    ),
    #[error(transparent)]
    BlockMalformed(
        #[from]
        #[backtrace]
        odf::storage::BlockMalformedError,
    ),
    #[error(transparent)]
    InvalidInterval(
        #[from]
        #[backtrace]
        odf::dataset::InvalidIntervalError,
    ),
    #[error("Data doesn't match metadata")]
    DataDoesNotMatchMetadata(
        #[from]
        #[backtrace]
        DataDoesNotMatchMetadata,
    ),
    #[error("Checkpoint doesn't match metadata")]
    CheckpointDoesNotMatchMetadata(
        #[from]
        #[backtrace]
        CheckpointDoesNotMatchMetadata,
    ),
    #[error(transparent)]
    VerifyTransform(
        #[from]
        #[backtrace]
        VerifyTransformError,
    ),
    #[error(transparent)]
    Access(
        #[from]
        #[backtrace]
        odf::AccessError,
    ),
    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

impl From<odf::DatasetRefUnresolvedError> for VerificationError {
    fn from(v: odf::DatasetRefUnresolvedError) -> Self {
        match v {
            odf::DatasetRefUnresolvedError::NotFound(e) => VerificationError::DatasetNotFound(e),
            odf::DatasetRefUnresolvedError::Internal(e) => VerificationError::Internal(e),
        }
    }
}

impl From<odf::GetRefError> for VerificationError {
    fn from(v: odf::GetRefError) -> Self {
        match v {
            odf::GetRefError::NotFound(e) => VerificationError::RefNotFound(e),
            odf::GetRefError::Access(e) => VerificationError::Internal(e.int_err()),
            odf::GetRefError::Internal(e) => VerificationError::Internal(e),
        }
    }
}

impl From<odf::IterBlocksError> for VerificationError {
    fn from(v: odf::IterBlocksError) -> Self {
        match v {
            odf::IterBlocksError::RefNotFound(e) => VerificationError::RefNotFound(e),
            odf::IterBlocksError::BlockNotFound(e) => VerificationError::BlockNotFound(e),
            odf::IterBlocksError::BlockVersion(e) => VerificationError::BlockVersion(e),
            odf::IterBlocksError::BlockMalformed(e) => VerificationError::BlockMalformed(e),
            odf::IterBlocksError::InvalidInterval(e) => VerificationError::InvalidInterval(e),
            odf::IterBlocksError::Access(e) => VerificationError::Internal(e.int_err()),
            odf::IterBlocksError::Internal(e) => VerificationError::Internal(e),
        }
    }
}

impl From<DatasetPermissionError> for VerificationError {
    fn from(v: DatasetPermissionError) -> Self {
        v.into_error()
    }
}

impl From<odf::GetBlockError> for VerificationError {
    fn from(v: odf::GetBlockError) -> Self {
        match v {
            odf::GetBlockError::NotFound(e) => Self::BlockNotFound(e),
            odf::GetBlockError::BlockVersion(e) => Self::BlockVersion(e),
            odf::GetBlockError::BlockMalformed(e) => Self::BlockMalformed(e),
            odf::GetBlockError::Access(e) => Self::Internal(e.int_err()),
            odf::GetBlockError::Internal(e) => Self::Internal(e),
        }
    }
}

impl From<VerifyTransformPlanError> for VerificationError {
    fn from(v: VerifyTransformPlanError) -> Self {
        Self::VerifyTransform(VerifyTransformError::Plan(v))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DataVerificationError {
    /// The storage has no such file
    FileNotFound {
        physical_hash: odf::Multihash,
    },
    SizeMismatch {
        expected: u64,
        actual: u64,
    },
    PhysicalHashMismatch {
        expected: odf::Multihash,
        actual: odf::Multihash,
    },
    LogicalHashMismatch {
        expected: odf::Multihash,
        actual: odf::Multihash,
    },
}

#[derive(Error, Debug)]
pub struct DataDoesNotMatchMetadata {
    pub block_hash: odf::Multihash,
    pub error: DataVerificationError,
}

impl Display for DataDoesNotMatchMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.error {
            DataVerificationError::FileNotFound { physical_hash } => write!(
                f,
                "Data file {physical_hash} of block {} is missing",
                self.block_hash,
            ),
            DataVerificationError::SizeMismatch { expected, actual } => write!(
                f,
                "Data size for block {} is expected to be {expected} but actual {actual}",
                self.block_hash,
            ),
            DataVerificationError::PhysicalHashMismatch { expected, actual } => write!(
                f,
                "Data physical hash for block {} is expected to be {expected} but actual {actual}",
                self.block_hash,
            ),
            DataVerificationError::LogicalHashMismatch { expected, actual } => write!(
                f,
                "Data logical hash for block {} is expected to be {expected} but actual {actual}",
                self.block_hash,
            ),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub struct DataNotReproducible {
    pub block_hash: odf::Multihash,
    pub expected_event: Box<odf::MetadataEvent>,
    pub actual_event: Box<odf::MetadataEvent>,
}

impl Display for DataNotReproducible {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "At block {:?} expected event {:?} but got non-equivalent event {:?}",
            self.block_hash, self.expected_event, self.actual_event
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CheckpointVerificationError {
    /// The storage has no such file
    FileNotFound {
        physical_hash: odf::Multihash,
    },
    SizeMismatch {
        expected: u64,
        actual: u64,
    },
    PhysicalHashMismatch {
        expected: odf::Multihash,
        actual: odf::Multihash,
    },
}

#[derive(Error, Debug)]
pub struct CheckpointDoesNotMatchMetadata {
    pub block_hash: odf::Multihash,
    pub error: CheckpointVerificationError,
}

impl Display for CheckpointDoesNotMatchMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.error {
            CheckpointVerificationError::FileNotFound { physical_hash } => write!(
                f,
                "Checkpoint file {physical_hash} of block {} is missing",
                self.block_hash,
            ),
            CheckpointVerificationError::SizeMismatch { expected, actual } => write!(
                f,
                "Checkpoint size for block {} is expected to be {expected} but actual {actual}",
                self.block_hash,
            ),
            CheckpointVerificationError::PhysicalHashMismatch { expected, actual } => write!(
                f,
                "Checkpoint physical hash for block {} is expected to be {expected} but actual \
                 {actual}",
                self.block_hash,
            ),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
