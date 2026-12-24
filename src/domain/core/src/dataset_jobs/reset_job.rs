// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use job_hooks::{JobAttempt, JobError, JobHookError};
use kamu_datasets::DatasetPermissionError;

use crate::{ResetExecutionError, ResetPlanningError, ResetResult};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resets one dataset to an earlier block in one short transaction: it
/// authorizes the reset for the acting principal, checks the expected old
/// head and moves `HEAD` with a compare-and-swap.
///
/// It calls only the commit hook of `attempt`, in that transaction, and nothing
/// when `HEAD` is already at the new head
#[async_trait::async_trait]
pub trait ResetJob: Send + Sync {
    async fn run(
        &self,
        target: &odf::DatasetHandle,
        maybe_new_head: Option<&odf::Multihash>,
        maybe_old_head: Option<&odf::Multihash>,
        attempt: ResetJobAttempt<'_>,
    ) -> Result<ResetResult, ResetError>;
}

/// The job has no plan to report: it plans and commits at once
pub type ResetJobAttempt<'a> = JobAttempt<'a, (), ResetResult>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum ResetError {
    #[error(transparent)]
    NotFound(#[from] odf::DatasetNotFoundError),

    #[error(transparent)]
    Planning(
        #[from]
        #[backtrace]
        ResetPlanningError,
    ),

    #[error(transparent)]
    Execution(
        #[from]
        #[backtrace]
        ResetExecutionError,
    ),

    #[error(transparent)]
    Access(
        #[from]
        #[backtrace]
        odf::AccessError,
    ),

    /// A hook of the attempt ended the job; nothing was committed
    #[error(transparent)]
    Hook(#[from] JobHookError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl JobError for ResetError {
    fn hook_error(&self) -> Option<&JobHookError> {
        if let Self::Hook(e) = self {
            Some(e)
        } else {
            None
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<DatasetPermissionError> for ResetError {
    fn from(v: DatasetPermissionError) -> Self {
        v.into_error()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
