// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use job_hooks::{JobError, JobHookError};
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
}

impl<TJobError> From<InternalError> for SyncTaskError<TJobError> {
    fn from(e: InternalError) -> Self {
        Self::Endpoint(e.into())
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
            Self::Endpoint(_) => None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
