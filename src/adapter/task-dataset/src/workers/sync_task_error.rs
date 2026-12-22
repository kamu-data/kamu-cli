// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;

use internal_error::InternalError;
use job_hooks::{JobError, JobHookError};
use kamu_core::{SyncError, SyncFromJobError, SyncToJobError};
use kamu_task_system::SyncDirection;
use thiserror::Error;

use crate::workers::SyncTaskEndpointError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why a sync task's run ended without a result: its endpoint, or its job
#[derive(Debug, Error)]
pub(crate) enum SyncTaskError<TJobError> {
    #[error(transparent)]
    Endpoint(#[from] SyncTaskEndpointError),

    #[error(transparent)]
    Job(TJobError),

    #[error(transparent)]
    Internal(#[from] InternalError),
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

/// The error of a sync job, sorted the same way for both directions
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
