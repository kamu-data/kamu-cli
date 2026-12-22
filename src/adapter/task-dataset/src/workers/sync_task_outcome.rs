// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{ErrorIntoInternal, InternalError};
use kamu_core::{SyncError, SyncRefMovedError};
use kamu_task_system::SyncDirection;
use odf::metadata::tasks::TaskOutcome;

use crate::workers::{
    JobTaskOutcome,
    SyncJobError,
    SyncJobFailure,
    SyncTaskEndpointError,
    SyncTaskError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Builds the outcomes of sync tasks that failed. An error's own message is
/// not used, as it may name the remote's internals
pub(crate) struct SyncTaskOutcome;

impl SyncTaskOutcome {
    /// The outcome of a failed sync of `target`; an internal error stays one
    pub(crate) fn failed<TJobError: SyncJobError>(
        target: &odf::DatasetHandle,
        error: SyncTaskError<TJobError>,
    ) -> Result<TaskOutcome, InternalError> {
        match &error {
            SyncTaskError::Endpoint(e) => match Self::failed_by_endpoint(e) {
                Some(outcome) => Ok(outcome),
                None => Err(error.int_err()),
            },
            SyncTaskError::Job(e) => match e.failure() {
                SyncJobFailure::LocalDatasetNotFound(e) => {
                    JobTaskOutcome::failed_by_missing_dataset(e, target)
                }
                SyncJobFailure::LocalAccess(e) => JobTaskOutcome::failed_by_access(e, target),
                SyncJobFailure::Sync(e) => Self::failed_by_sync(e, TJobError::DIRECTION),
                SyncJobFailure::Hook => Err(error.int_err()),
            },
            SyncTaskError::Internal(_) => Err(error.int_err()),
        }
    }

    /// `None` for an internal error
    fn failed_by_endpoint(error: &SyncTaskEndpointError) -> Option<TaskOutcome> {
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
    ) -> Result<TaskOutcome, InternalError> {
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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
