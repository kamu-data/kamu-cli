// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use job_hooks::{JobError, JobHookError, MAX_INTERRUPTED_TRIES};
use kamu_accounts::Principal;
use kamu_datasets::{
    DatasetOperation,
    DatasetOperationGuard,
    DatasetOperationRequest,
    DatasetPermissionError,
    DatasetRegistry,
    DatasetRegistryExt,
    ResolvedDataset,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resolves a job's target by its ID in the current transaction. A job
/// re-resolves its target in each transaction, so a dataset deleted since the
/// previous one is not found
pub(crate) async fn resolve_job_target<E>(
    dataset_registry: &dyn DatasetRegistry,
    target: &odf::DatasetHandle,
) -> Result<ResolvedDataset, E>
where
    E: From<odf::DatasetNotFoundError> + From<InternalError>,
{
    let target_ref = target.did.as_local_ref();
    dataset_registry
        .try_get_dataset_by_ref(&target_ref)
        .await?
        .ok_or_else(|| odf::DatasetNotFoundError::new(target_ref).into())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Checks that the principal may run `operation` on the job's target, then
/// resolves the target in the current transaction
pub(crate) async fn authorize_and_resolve_job_target<E>(
    dataset_operation_guard: &dyn DatasetOperationGuard,
    dataset_registry: &dyn DatasetRegistry,
    principal: &Principal,
    target: &odf::DatasetHandle,
    operation: DatasetOperation,
) -> Result<ResolvedDataset, E>
where
    E: From<DatasetPermissionError> + From<odf::DatasetNotFoundError> + From<InternalError>,
{
    dataset_operation_guard
        .check_operation(
            principal,
            &DatasetOperationRequest::new(target.clone(), operation),
        )
        .await?;
    resolve_job_target::<E>(dataset_registry, target).await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs a job's commit, each call of `commit` in a transaction of its own,
/// again while its hook reports [`JobHookError::Interrupted`]. After
/// [`MAX_INTERRUPTED_TRIES`] interrupted commits the job fails with an internal
/// error, not an interruption, after which the caller would run the whole job
/// again
pub(crate) async fn retry_interrupted_commit<E, F, Fut>(mut commit: F) -> Result<(), E>
where
    E: JobError + From<InternalError>,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), E>>,
{
    for _ in 0..MAX_INTERRUPTED_TRIES {
        let committed = commit().await;
        if let Some(JobHookError::Interrupted) = committed.as_ref().err().and_then(E::hook_error) {
            continue;
        }
        return committed;
    }

    Err(InternalError::new(format!(
        "Each of {MAX_INTERRUPTED_TRIES} attempts to commit was interrupted by another writer"
    ))
    .into())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Moves the job target's `HEAD` from `old_head` to `new_head` in the current
/// transaction, re-resolving the target first: the blocks were written with no
/// transaction open, and the dataset may have been deleted meanwhile. Without
/// `old_head`, `HEAD` must not exist yet
pub(crate) async fn commit_job_head<E>(
    dataset_registry: &dyn DatasetRegistry,
    target: &odf::DatasetHandle,
    old_head: Option<&odf::Multihash>,
    new_head: &odf::Multihash,
) -> Result<(), E>
where
    E: From<odf::DatasetNotFoundError> + From<odf::dataset::SetChainRefError> + From<InternalError>,
{
    let dataset = resolve_job_target::<E>(dataset_registry, target).await?;
    dataset
        .as_metadata_chain()
        .set_ref(
            &odf::BlockRef::Head,
            old_head,
            new_head,
            odf::dataset::SetRefOpts {
                validate_block_present: true,
            },
        )
        .await?;
    Ok(())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
