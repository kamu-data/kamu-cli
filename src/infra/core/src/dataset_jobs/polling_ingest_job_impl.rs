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
use job_hooks::{JobHookError, MAX_INTERRUPTED_TRIES};
use kamu_accounts::Principal;
use kamu_core::{
    DataWriterMetadataState,
    PollingIngestJob,
    PollingIngestJobAttempt,
    PollingIngestJobError,
    PollingIngestListener,
    PollingIngestOptions,
    PollingIngestPlan,
    PollingIngestPlanError,
    PollingIngestPlanPayload,
    PollingIngestPlanner,
    PollingIngestResult,
    PollingIngestService,
};
use kamu_datasets::{DatasetOperation, DatasetOperationGuard, DatasetRegistry};

use super::job_target::{
    authorize_and_resolve_job_target,
    commit_job_head,
    too_many_interrupted_commits,
};
use crate::IngestEnvVarsResolver;
use crate::utils::span_outcome::SpanOutcome;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component(pub)]
#[interface(dyn PollingIngestJob)]
pub struct PollingIngestJobImpl {
    catalog: dill::Catalog,
    polling_ingest_service: Arc<dyn PollingIngestService>,
    principal: Arc<Principal>,
}

impl PollingIngestJobImpl {
    async fn ingest_and_commit(
        &self,
        target_handle: &odf::DatasetHandle,
        options: PollingIngestOptions,
        maybe_continuation: Option<Box<DataWriterMetadataState>>,
        maybe_listener: Option<Arc<dyn PollingIngestListener>>,
        attempt: PollingIngestJobAttempt<'_>,
    ) -> Result<PollingIngestResult, PollingIngestJobError> {
        // 1: Authorize and plan
        let (target, plan, env_vars) =
            transaction!(|transaction_catalog,
                          dataset_operation_guard: Arc<dyn DatasetOperationGuard>,
                          dataset_registry: Arc<dyn DatasetRegistry>,
                          planner: Arc<dyn PollingIngestPlanner>,
                          env_vars_resolver: Arc<IngestEnvVarsResolver>| {
                let target = authorize_and_resolve_job_target::<PollingIngestJobError>(
                    dataset_operation_guard.as_ref(),
                    dataset_registry.as_ref(),
                    &self.principal,
                    target_handle,
                    DatasetOperation::PollingIngest,
                )
                .await?;
                let plan = match maybe_continuation {
                    Some(metadata_state) => PollingIngestPlan::new(target_handle, metadata_state)
                        .map_err(PollingIngestPlanError::from)?,
                    None => planner.plan_ingest(target.clone()).await?,
                };
                let env_vars = env_vars_resolver
                    .resolve(&target_handle.did)
                    .await
                    .map_err(PollingIngestPlanError::Internal)?;
                target.detach_from_transaction();

                let payload = PollingIngestPlanPayload::from_plan(target_handle.id.clone(), &plan);
                attempt
                    .hooks
                    .on_planned(&transaction_catalog, &payload)
                    .await?;

                (target, plan, env_vars)
            });

        // 2: Fetch, read and stage, with no transaction open
        let result = self
            .polling_ingest_service
            .ingest(
                target,
                plan,
                options,
                &env_vars,
                &attempt.operation_id,
                maybe_listener,
            )
            .await?;

        let PollingIngestResult::Updated {
            old_head, new_head, ..
        } = &result
        else {
            return Ok(result);
        };

        // 3: Commit the appended blocks. An interrupted commit is redone alone: some
        // sources, such as MQTT, do not deliver the same data to another fetch
        for _ in 0..MAX_INTERRUPTED_TRIES {
            let committed = transaction!(|transaction_catalog,
                                          dataset_registry: Arc<dyn DatasetRegistry>|
             -> Result<_, PollingIngestJobError> {
                attempt
                    .hooks
                    .on_commit(&transaction_catalog, &result)
                    .await?;
                commit_job_head::<PollingIngestJobError>(
                    dataset_registry.as_ref(),
                    target_handle,
                    Some(old_head),
                    new_head,
                )
                .await
            });
            if let Err(PollingIngestJobError::Hook(JobHookError::Interrupted)) = committed {
                continue;
            }
            return committed.map(|()| result);
        }

        Err(too_many_interrupted_commits().into())
    }

    fn span_outcome(result: &Result<PollingIngestResult, PollingIngestJobError>) -> SpanOutcome {
        match result {
            Ok(PollingIngestResult::Updated { .. }) => SpanOutcome::Updated,
            Ok(PollingIngestResult::UpToDate { .. }) => SpanOutcome::UpToDate,
            Err(PollingIngestJobError::NotFound(_)) => SpanOutcome::DatasetDeleted,
            Err(PollingIngestJobError::RefCASFailed(_)) => SpanOutcome::RefMoved,
            Err(PollingIngestJobError::Access(_)) => SpanOutcome::NotAllowed,
            Err(PollingIngestJobError::Hook(JobHookError::Stopped | JobHookError::Interrupted)) => {
                SpanOutcome::Stopped
            }
            // A dataset without a polling source has nothing to ingest, which its callers report
            // as up to date
            Err(PollingIngestJobError::Planning(PollingIngestPlanError::SourceNotDefined(_))) => {
                SpanOutcome::UpToDate
            }
            Err(
                PollingIngestJobError::Planning(
                    PollingIngestPlanError::ScanMetadata(_) | PollingIngestPlanError::Internal(_),
                )
                | PollingIngestJobError::Ingest(_)
                | PollingIngestJobError::Hook(JobHookError::Internal(_))
                | PollingIngestJobError::Internal(_),
            ) => SpanOutcome::Failed,
        }
    }
}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl PollingIngestJob for PollingIngestJobImpl {
    #[tracing::instrument(level = "info", name = PollingIngestJobImpl_run, skip_all, fields(target = %target, outcome))]
    async fn run(
        &self,
        target: &odf::DatasetHandle,
        options: PollingIngestOptions,
        maybe_continuation: Option<Box<DataWriterMetadataState>>,
        maybe_listener: Option<Arc<dyn PollingIngestListener>>,
        attempt: PollingIngestJobAttempt<'_>,
    ) -> Result<PollingIngestResult, PollingIngestJobError> {
        let result = self
            .ingest_and_commit(target, options, maybe_continuation, maybe_listener, attempt)
            .await;
        Self::span_outcome(&result).record();
        result
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
