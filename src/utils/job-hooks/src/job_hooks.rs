// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use random_strings::get_random_name;
use thiserror::Error;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Lets the caller of a job, such as a task, record its progress in the job's
/// own transactions: what a hook writes and what the job does in the same
/// transaction are kept or lost together. An error of a hook rolls the
/// transaction back and ends the job.
///
/// `TPlan` is the stored form of the job's plan, `TResult` the job's result
#[async_trait::async_trait]
pub trait JobHooks<TPlan, TResult>: Send + Sync {
    /// Runs when the job has a plan, also the stored plan of the attempt: last
    /// in the transaction that made it, or in one of its own when the job plans
    /// with no transaction open. A job whose doc says so does not call it
    async fn on_planned(
        &self,
        transaction_catalog: &dill::Catalog,
        plan: &TPlan,
    ) -> Result<(), JobHookError>;

    /// Runs in the transaction that commits the result, before the commit. Not
    /// called when the job has nothing to commit
    async fn on_commit(
        &self,
        transaction_catalog: &dill::Catalog,
        result: &TResult,
    ) -> Result<(), JobHookError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum JobHookError {
    /// The caller no longer wants the job to commit
    #[error("Job stopped by its caller")]
    Stopped,

    /// Another writer changed what the hook writes. A job that commits in a
    /// transaction of its own redoes an interrupted commit itself; otherwise it
    /// ends and can be run again
    #[error("Job progress changed concurrently")]
    Interrupted,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Tries in a row that end with [`JobHookError::Interrupted`] before giving up:
/// the job's tries to commit, and its caller's runs of a job that ended with it
pub const MAX_INTERRUPTED_TRIES: usize = 3;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The error of a job that takes hooks
pub trait JobError: From<JobHookError> {
    /// The error of the hook that ended the job, if one did
    fn hook_error(&self) -> Option<&JobHookError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// One attempt to run a job
pub struct JobAttempt<'a, TPlan, TResult> {
    /// Unique per attempt: what the attempt stages is kept apart by it
    pub operation_id: String,
    /// The plan an earlier attempt recorded, followed while it still holds
    pub maybe_stored_plan: Option<TPlan>,
    pub hooks: &'a dyn JobHooks<TPlan, TResult>,
}

impl<TPlan: Sync, TResult: Sync> JobAttempt<'_, TPlan, TResult> {
    /// For a caller that records no progress, such as a CLI command
    pub fn untracked() -> Self {
        Self {
            operation_id: get_random_name(None, 10),
            maybe_stored_plan: None,
            hooks: &NoJobHooks,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Hooks that do nothing
struct NoJobHooks;

#[async_trait::async_trait]
impl<TPlan: Sync, TResult: Sync> JobHooks<TPlan, TResult> for NoJobHooks {
    async fn on_planned(
        &self,
        _transaction_catalog: &dill::Catalog,
        _plan: &TPlan,
    ) -> Result<(), JobHookError> {
        Ok(())
    }

    async fn on_commit(
        &self,
        _transaction_catalog: &dill::Catalog,
        _result: &TResult,
    ) -> Result<(), JobHookError> {
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
