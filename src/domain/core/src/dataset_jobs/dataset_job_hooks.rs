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

/// Lets the caller of a dataset job, such as a task, record its progress in
/// the job's own transactions: what a hook writes and what the job does in the
/// same transaction are kept or lost together. An error of a hook rolls the
/// transaction back and ends the job.
///
/// `TPlan` is the stored form of the job's plan, `TResult` the job's result
#[async_trait::async_trait]
pub trait DatasetJobHooks<TPlan, TResult>: Send + Sync {
    /// Runs last in the transaction that made the plan, also when it is the
    /// stored plan of the attempt
    async fn on_planned(
        &self,
        transaction_catalog: &dill::Catalog,
        plan: &TPlan,
    ) -> Result<(), DatasetJobHookError>;

    /// Runs in the transaction that moves `HEAD`, before it moves. Not called
    /// when the job has nothing to commit
    async fn on_commit(
        &self,
        transaction_catalog: &dill::Catalog,
        result: &TResult,
    ) -> Result<(), DatasetJobHookError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum DatasetJobHookError {
    /// The caller no longer wants the job to commit
    #[error("Job stopped by its caller")]
    Stopped,

    /// Another writer changed what the hook writes; the job can be run again
    #[error("Job progress changed concurrently")]
    Interrupted,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// One attempt to run a dataset job
pub struct DatasetJobAttempt<'a, TPlan, TResult> {
    /// Unique per attempt: what the attempt stages is kept apart by it
    pub operation_id: String,
    /// The plan an earlier attempt recorded, followed while it still holds
    pub maybe_stored_plan: Option<TPlan>,
    pub hooks: &'a dyn DatasetJobHooks<TPlan, TResult>,
}

impl<TPlan: Sync, TResult: Sync> DatasetJobAttempt<'_, TPlan, TResult> {
    /// For a caller that records no progress, such as `kamu pull`
    pub fn untracked() -> Self {
        Self {
            operation_id: get_random_name(None, 10),
            maybe_stored_plan: None,
            hooks: &NoDatasetJobHooks,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Hooks that do nothing
struct NoDatasetJobHooks;

#[async_trait::async_trait]
impl<TPlan: Sync, TResult: Sync> DatasetJobHooks<TPlan, TResult> for NoDatasetJobHooks {
    async fn on_planned(
        &self,
        _transaction_catalog: &dill::Catalog,
        _plan: &TPlan,
    ) -> Result<(), DatasetJobHookError> {
        Ok(())
    }

    async fn on_commit(
        &self,
        _transaction_catalog: &dill::Catalog,
        _result: &TResult,
    ) -> Result<(), DatasetJobHookError> {
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
