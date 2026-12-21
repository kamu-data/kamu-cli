// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use database_common::transaction;
use dill::{component, interface};
use internal_error::InternalError;
use job_hooks::{JobHookError, MAX_INTERRUPTED_TRIES};
use kamu_accounts::Principal;
use kamu_core::{
    TransformElaborateError,
    TransformElaboration,
    TransformExecutionPlan,
    TransformExecutor,
    TransformJob,
    TransformJobAttempt,
    TransformJobError,
    TransformListener,
    TransformPlanPayload,
    TransformPlanner,
    TransformRebuildError,
    TransformResult,
};
use kamu_datasets::{
    DatasetOperation,
    DatasetOperationGuard,
    DatasetOperationRequest,
    DatasetRegistry,
};

use super::job_target::{commit_job_head, resolve_job_target, too_many_interrupted_commits};
use crate::utils::span_outcome::SpanOutcome;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component(pub)]
#[interface(dyn TransformJob)]
pub struct TransformJobImpl {
    catalog: dill::Catalog,
    transform_executor: Arc<dyn TransformExecutor>,
    principal: Arc<Principal>,
}

impl TransformJobImpl {
    async fn elaborate_execute_and_commit(
        &self,
        target_handle: &odf::DatasetHandle,
        maybe_listener: Option<Arc<dyn TransformListener>>,
        attempt: TransformJobAttempt<'_>,
    ) -> Result<TransformResult, TransformJobError> {
        // 1: Authorize and elaborate
        let elaborated =
            transaction!(|transaction_catalog,
                          dataset_operation_guard: Arc<dyn DatasetOperationGuard>,
                          dataset_registry: Arc<dyn DatasetRegistry>,
                          planner: Arc<dyn TransformPlanner>| {
                let target = resolve_job_target::<TransformJobError>(
                    dataset_registry.as_ref(),
                    target_handle,
                )
                .await?;

                // A plan stored by an earlier attempt fixes the heads to process
                let maybe_rebuilt_plan = match &attempt.maybe_stored_plan {
                    Some(stored_plan) => Self::usable_rebuilt_plan(
                        planner.rebuild_transform(target.clone(), stored_plan).await,
                    )?,
                    None => None,
                };
                let elaboration = match maybe_rebuilt_plan {
                    Some(plan) => Ok(TransformElaboration::Elaborated(plan)),
                    None => planner.elaborate_transform(target.clone()).await,
                };

                // Access covers exactly what the elaboration read, or the input its error
                // names, and is checked before any of its results is used
                let inputs = match &elaboration {
                    Ok(TransformElaboration::Elaborated(plan)) => plan
                        .request
                        .inputs
                        .iter()
                        .map(|input| input.dataset_handle.clone())
                        .collect(),
                    Ok(TransformElaboration::UpToDate { inputs }) => inputs.clone(),
                    Err(e) => e.named_input().cloned().into_iter().collect(),
                };
                dataset_operation_guard
                    .check_operation(
                        &self.principal,
                        &DatasetOperationRequest::new(
                            target_handle.clone(),
                            DatasetOperation::Transform { inputs },
                        ),
                    )
                    .await?;
                let elaboration = elaboration?;

                target.detach_from_transaction();
                match elaboration {
                    TransformElaboration::Elaborated(plan) => {
                        plan.datasets_map.detach_from_transaction();
                        let payload = TransformPlanPayload::from_request(&plan.request);
                        attempt
                            .hooks
                            .on_planned(&transaction_catalog, &payload)
                            .await?;
                        Some((target, plan))
                    }
                    TransformElaboration::UpToDate { .. } => None,
                }
            });

        let Some((target, plan)) = elaborated else {
            return Ok(TransformResult::UpToDate);
        };

        // 2: Run the engine, with no transaction open
        let (_, result) = self
            .transform_executor
            .execute_transform(target, plan, &attempt.operation_id, maybe_listener)
            .await;
        let result = result?;

        let TransformResult::Updated {
            old_head, new_head, ..
        } = &result
        else {
            return Ok(result);
        };

        // 3: Commit the appended blocks. An interrupted commit is redone alone, without
        // another run of the engine
        for _ in 0..MAX_INTERRUPTED_TRIES {
            let committed = transaction!(|transaction_catalog,
                                          dataset_registry: Arc<dyn DatasetRegistry>|
             -> Result<_, TransformJobError> {
                attempt
                    .hooks
                    .on_commit(&transaction_catalog, &result)
                    .await?;
                commit_job_head::<TransformJobError>(
                    dataset_registry.as_ref(),
                    target_handle,
                    Some(old_head),
                    new_head,
                )
                .await
            });
            if let Err(TransformJobError::Hook(JobHookError::Interrupted)) = committed {
                continue;
            }
            return committed.map(|()| result);
        }

        Err(too_many_interrupted_commits().into())
    }

    /// `None` when the stored plan no longer holds and a fresh one is needed
    fn usable_rebuilt_plan(
        rebuilt: Result<TransformExecutionPlan, TransformRebuildError>,
    ) -> Result<Option<TransformExecutionPlan>, InternalError> {
        match rebuilt {
            Ok(plan) => Ok(Some(plan)),
            Err(TransformRebuildError::HeadMoved(e)) => {
                tracing::info!(error_msg = %e, "Stored transform plan is outdated, planning afresh");
                Ok(None)
            }
            Err(TransformRebuildError::Mismatch(e)) => {
                tracing::error!(
                    error = ?e,
                    error_msg = %e,
                    "Stored transform plan could not be rebuilt, planning afresh"
                );
                Ok(None)
            }
            Err(TransformRebuildError::Internal(e)) => Err(e),
        }
    }

    fn span_outcome(result: &Result<TransformResult, TransformJobError>) -> SpanOutcome {
        match result {
            Ok(TransformResult::Updated { .. }) => SpanOutcome::Updated,
            Ok(TransformResult::UpToDate) => SpanOutcome::UpToDate,
            Err(TransformJobError::NotFound(_)) => SpanOutcome::DatasetDeleted,
            Err(TransformJobError::RefCASFailed(_)) => SpanOutcome::RefMoved,
            Err(TransformJobError::Access(_)) => SpanOutcome::NotAllowed,
            Err(TransformJobError::Hook(JobHookError::Stopped | JobHookError::Interrupted)) => {
                SpanOutcome::Stopped
            }
            // An input without new data leaves nothing to transform; a flow treats it as up to
            // date, while `kamu pull` reports it
            Err(TransformJobError::Elaborate(TransformElaborateError::InputNotPulled(_))) => {
                SpanOutcome::UpToDate
            }
            Err(
                TransformJobError::Elaborate(
                    TransformElaborateError::TransformNotDefined(_)
                    | TransformElaborateError::InputsChanged(_)
                    | TransformElaborateError::InputNotFound(_)
                    | TransformElaborateError::InvalidInputInterval(_)
                    | TransformElaborateError::Internal(_),
                )
                | TransformJobError::Execute(_)
                | TransformJobError::Hook(JobHookError::Internal(_))
                | TransformJobError::Internal(_),
            ) => SpanOutcome::Failed,
        }
    }
}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TransformJob for TransformJobImpl {
    #[tracing::instrument(level = "info", name = TransformJobImpl_run, skip_all, fields(target = %target, outcome))]
    async fn run(
        &self,
        target: &odf::DatasetHandle,
        maybe_listener: Option<Arc<dyn TransformListener>>,
        attempt: TransformJobAttempt<'_>,
    ) -> Result<TransformResult, TransformJobError> {
        let result = self
            .elaborate_execute_and_commit(target, maybe_listener, attempt)
            .await;
        Self::span_outcome(&result).record();
        result
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
