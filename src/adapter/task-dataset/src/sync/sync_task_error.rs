// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;

use internal_error::{ErrorIntoInternal, InternalError};
use job_hooks::{JobError, JobHookError};
use kamu_core::{SyncError, SyncFromJobError, SyncRefMovedError, SyncToJobError};
use kamu_task_system::SyncDirection;
use thiserror::Error;

use crate::{JobTaskOutcome, SyncTaskEndpointError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why a sync task's run ended without a result: its endpoint, or its job
#[derive(Debug, Error)]
pub enum SyncTaskError<TJobError> {
    #[error(transparent)]
    Endpoint(#[from] SyncTaskEndpointError),

    #[error(transparent)]
    Job(TJobError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl<TJobError> SyncTaskError<TJobError> {
    /// The outcome of the failed sync of `target`; an internal error stays one.
    /// The message of a sync error is not used, as it may name the remote's
    /// internals
    pub(crate) fn into_outcome(
        self,
        target: &odf::DatasetHandle,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError>
    where
        TJobError: SyncJobError,
    {
        match &self {
            Self::Endpoint(e) => match Self::failed_by_endpoint(e) {
                Some(outcome) => Ok(outcome),
                None => Err(self.int_err()),
            },
            Self::Job(e) => match e.failure() {
                SyncJobFailure::LocalDatasetNotFound(e) => {
                    JobTaskOutcome::failed_by_missing_dataset(e, target)
                }
                SyncJobFailure::LocalAccess(e) => JobTaskOutcome::failed_by_access(e, target),
                SyncJobFailure::Sync(e) => Self::failed_by_sync(e, TJobError::DIRECTION),
                SyncJobFailure::Hook => Err(self.int_err()),
            },
            Self::Internal(_) => Err(self.int_err()),
        }
    }

    /// `None` for an internal error
    fn failed_by_endpoint(
        error: &SyncTaskEndpointError,
    ) -> Option<odf::metadata::tasks::TaskOutcome> {
        Some(match error {
            // The reason names the URL and the rule, which every reader of the task sees
            SyncTaskEndpointError::Rejected(e) => {
                JobTaskOutcome::failed(e, format!("The task may not sync: {e}"), false)
            }
            SyncTaskEndpointError::CredentialNotFound(_) => JobTaskOutcome::failed(
                error,
                "A credential that the task names does not exist, or the task may not use it",
                false,
            ),
            SyncTaskEndpointError::InvalidCredential => {
                JobTaskOutcome::failed(error, error.to_string(), false)
            }
            SyncTaskEndpointError::Internal(_) => return None,
        })
    }

    fn failed_by_sync(
        error: &SyncError,
        direction: SyncDirection,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        let (moved, ahead, corrupted) = match direction {
            SyncDirection::Pull => (
                "The dataset was changed by another writer during the pull",
                "The local dataset is ahead of the remote one",
                "The remote dataset is corrupted",
            ),
            SyncDirection::Push => (
                "The remote dataset was changed by another writer during the push",
                "The remote dataset is ahead of the local one",
                "The local dataset is corrupted",
            ),
        };
        let message = match error {
            SyncError::RefMoved(SyncRefMovedError {
                reported: Some(reported),
                ..
            }) => return JobTaskOutcome::failed_by_moved_head(reported, moved),
            // The remote did not say which heads it saw
            SyncError::RefMoved(SyncRefMovedError { reported: None, .. }) => {
                return Ok(JobTaskOutcome::failed(error, moved, true));
            }
            SyncError::Access(_) => "The remote refused access to the dataset",
            SyncError::DatasetNotFound(_) => "The remote dataset does not exist",
            SyncError::DatasetsDiverged(_) => {
                "The histories of the local and the remote dataset have diverged"
            }
            SyncError::DestinationAhead(_) => ahead,
            SyncError::DatasetIdMismatch(_) => "The remote dataset is a different dataset",
            SyncError::Corrupted(_) => corrupted,
            SyncError::UnsupportedProtocol(_)
            | SyncError::UnsupportedIpfsStorageType(_)
            | SyncError::RemoteByIdUnsupported(_)
            | SyncError::RepositoryNotFound(_)
            | SyncError::InvalidDestination(_) => "The URL of the remote dataset is not supported",
            SyncError::RefCollision(_)
            | SyncError::NameCollision(_)
            | SyncError::CreateDatasetFailed(_)
            | SyncError::OverwriteSeedBlock(_)
            | SyncError::Internal(_) => "The sync with the remote failed",
        };
        Ok(JobTaskOutcome::failed(
            error,
            message,
            error.is_recoverable(),
        ))
    }
}

impl<TJobError: From<JobHookError>> From<JobHookError> for SyncTaskError<TJobError> {
    fn from(e: JobHookError) -> Self {
        Self::Job(e.into())
    }
}

impl<TJobError: JobError> JobError for SyncTaskError<TJobError> {
    fn hook_error(&self) -> Option<&JobHookError> {
        match self {
            Self::Job(e) => e.hook_error(),
            Self::Endpoint(_) | Self::Internal(_) => None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The error of a sync job, sorted into the failures both directions share
pub(crate) trait SyncJobError: Error + Send + Sync + 'static {
    const DIRECTION: SyncDirection;

    fn failure(&self) -> SyncJobFailure<'_>;
}

/// What went wrong in a sync job
pub(crate) enum SyncJobFailure<'a> {
    /// The local dataset is gone, or the principal may not see it
    LocalDatasetNotFound(&'a odf::DatasetNotFoundError),
    /// The principal may not change or read the local dataset
    LocalAccess(&'a odf::AccessError),
    Sync(&'a SyncError),
    /// A hook ended the job
    Hook,
}

impl SyncJobError for SyncFromJobError {
    const DIRECTION: SyncDirection = SyncDirection::Pull;

    fn failure(&self) -> SyncJobFailure<'_> {
        match self {
            Self::TargetDeleted(e) => SyncJobFailure::LocalDatasetNotFound(e),
            Self::Access(e) => SyncJobFailure::LocalAccess(e),
            Self::Sync(e) => SyncJobFailure::Sync(e),
            Self::Hook(_) => SyncJobFailure::Hook,
        }
    }
}

impl SyncJobError for SyncToJobError {
    const DIRECTION: SyncDirection = SyncDirection::Push;

    fn failure(&self) -> SyncJobFailure<'_> {
        match self {
            Self::SourceNotFound(e) => SyncJobFailure::LocalDatasetNotFound(e),
            Self::Access(e) => SyncJobFailure::LocalAccess(e),
            Self::Sync(e) => SyncJobFailure::Sync(e),
            Self::Hook(_) => SyncJobFailure::Hook,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
