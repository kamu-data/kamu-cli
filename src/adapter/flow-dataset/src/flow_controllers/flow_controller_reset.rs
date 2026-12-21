// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_adapter_task_dataset as ats;
use kamu_core::ResetResult;
use kamu_datasets::DatasetEntryService;
use kamu_flow_system as fs;
use kamu_task_system as ts;
use kamu_task_system::TaskErrorPayload;

use crate::{
    DATASET_RESOURCE_TYPE,
    DatasetResourceUpdateDetails,
    DatasetTaskHelper,
    DatasetUpdateSource,
    FLOW_TYPE_DATASET_RESET,
    FlowConfigRuleReset,
    FlowScopeDataset,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct FlowControllerReset {
    catalog: dill::Catalog,
    flow_sensor_dispatcher: Arc<dyn fs::FlowSensorDispatcher>,
    dataset_task_helper: DatasetTaskHelper,
}

#[dill::component(pub)]
#[dill::interface(dyn fs::FlowController)]
#[dill::meta(fs::FlowControllerMeta {
    flow_type: FLOW_TYPE_DATASET_RESET,
})]
impl FlowControllerReset {
    pub fn new(
        catalog: dill::Catalog,
        flow_sensor_dispatcher: Arc<dyn fs::FlowSensorDispatcher>,
        dataset_entry_service: Arc<dyn DatasetEntryService>,
    ) -> Self {
        Self {
            catalog,
            flow_sensor_dispatcher,
            dataset_task_helper: DatasetTaskHelper::new(dataset_entry_service),
        }
    }
}

impl FlowControllerReset {
    fn reset_rule(flow: &fs::FlowState) -> Result<FlowConfigRuleReset, InternalError> {
        flow.config_snapshot
            .as_ref()
            .filter(|snapshot| snapshot.rule_type == FlowConfigRuleReset::TYPE_ID)
            .map(FlowConfigRuleReset::from_flow_config)
            .transpose()?
            .ok_or_else(|| InternalError::new("Reset flow cannot be called without configuration"))
    }

    /// The result of a reset that found `HEAD` at the new head already. The
    /// outcome of its task has no heads. A rule without a new head, for the
    /// `Seed`, has the expected head, which is then the same block
    fn unchanged_result(flow: &fs::FlowState) -> Result<ResetResult, InternalError> {
        let rule = Self::reset_rule(flow)?;
        let head = rule
            .new_head_hash
            .or(rule.old_head_hash)
            .ok_or_else(|| InternalError::new("Reset flow has neither head configured"))?;
        Ok(ResetResult {
            old_head: Some(head.clone()),
            new_head: head,
        })
    }

    fn map_failure(
        flow: &fs::FlowState,
        failed: odf::metadata::tasks::TaskOutcomeFailed,
    ) -> Result<ts::TaskError, InternalError> {
        if let Some(error) = &failed.error {
            if let Some(not_found) = ats::ResetHeadNotFound::from_task_error(error) {
                not_found.int_err()?;
                return Ok(ats::TaskErrorDatasetReset::ResetHeadNotFound.into_task_error());
            }
            // Not recoverable when `HEAD` was not at the head the rule expects
            if !failed.recoverable
                && let Some(head_moved) = ats::HeadMoved::from_task_error(error)
                && let ats::HeadMoved {
                    expected_head: Some(expected_head),
                    actual_head: Some(actual_head),
                } = head_moved.int_err()?
            {
                return Ok(ats::TaskErrorDatasetReset::OldHeadMismatch(
                    ats::DatasetResetOldHeadMismatch {
                        expected_head,
                        actual_head,
                    },
                )
                .into_task_error());
            }
        }
        DatasetTaskHelper::map_failure(flow, failed)
    }
}

#[async_trait::async_trait]
impl fs::FlowController for FlowControllerReset {
    fn flow_type(&self) -> &'static str {
        FLOW_TYPE_DATASET_RESET
    }

    #[tracing::instrument(name = "FlowControllerReset::build_task_logical_plan", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_logical_plan(
        &self,
        flow: &fs::FlowState,
    ) -> Result<ts::LogicalPlan, InternalError> {
        let dataset_id = FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id();

        let reset_rule = Self::reset_rule(flow)?;

        Ok(ats::LogicalPlanDatasetReset {
            dataset_id,
            new_head_hash: reset_rule.new_head_hash,
            old_head_hash: reset_rule.old_head_hash,
        }
        .into_logical_plan())
    }

    #[tracing::instrument(name = "FlowControllerReset::build_task_resource", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_resource(
        &self,
        flow: &fs::FlowState,
    ) -> Result<Option<fs::FlowTaskResource>, InternalError> {
        let Some(target) = self.dataset_task_helper.resolve_target(flow).await? else {
            return Ok(None);
        };
        let reset_rule = Self::reset_rule(flow)?;

        Ok(Some(fs::FlowTaskResource {
            account: target.account.clone(),
            spec: ts::TaskResourceSpecInput::Canonical(ts::TaskResourceSpec::Odf(
                odf::metadata::tasks::TaskSpec::Reset(odf::metadata::tasks::TaskSpecReset {
                    target: Some(target),
                    new_block_hash: reset_rule.new_head_hash,
                    old_block_hash: reset_rule.old_head_hash,
                    ..odf::metadata::tasks::TaskSpecReset::default()
                }),
            )),
        }))
    }

    async fn map_task_outcome(
        &self,
        flow: &fs::FlowState,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> Result<ts::TaskOutcome, InternalError> {
        use odf::metadata::tasks::TaskOutcome as Outcome;

        let reset_result = match outcome {
            Outcome::Success(success) => {
                ts::TaskPayload::from_success::<ats::ResetResultPayload>(success)
                    .int_err()?
                    .into()
            }
            Outcome::NoOp(_) => Self::unchanged_result(flow)?,
            Outcome::Failed(failed) => {
                return Ok(ts::TaskOutcome::Failed(Self::map_failure(flow, failed)?));
            }
            Outcome::Cancelled(_) => return Ok(ts::TaskOutcome::Cancelled),
        };
        Ok(ts::TaskOutcome::Success(
            ats::TaskResultDatasetReset { reset_result }.into_task_result(),
        ))
    }

    #[tracing::instrument(name = "FlowControllerReset::propagate_success", skip_all, fields(flow_id = %success_flow_state.flow_id))]
    async fn propagate_success(
        &self,
        success_flow_state: &fs::FlowState,
        task_result: &ts::TaskResult,
        finish_time: DateTime<Utc>,
    ) -> Result<(), InternalError> {
        let reset_result = ats::TaskResultDatasetReset::from_task_result(task_result)
            .int_err()?
            .reset_result;

        if reset_result.is_unchanged() {
            // No reset was performed, no propagation needed
            tracing::debug!(flow_id=%success_flow_state.flow_id, "No reset performed, skipping propagation");
            return Ok(());
        }

        let dataset_id = FlowScopeDataset::new(&success_flow_state.flow_binding.scope).dataset_id();

        tracing::debug!(flow_id=%success_flow_state.flow_id, %dataset_id, "Reset successful, propagating changes");

        let activation_cause =
            fs::FlowActivationCause::ResourceUpdate(fs::FlowActivationCauseResourceUpdate {
                activation_time: finish_time,
                changes: fs::ResourceChanges::Breaking,
                resource_type: DATASET_RESOURCE_TYPE.to_string(),
                details: serde_json::to_value(DatasetResourceUpdateDetails {
                    dataset_id: dataset_id.clone(),
                    source: DatasetUpdateSource::UpstreamFlow {
                        flow_type: success_flow_state.flow_binding.flow_type.clone(),
                        flow_id: success_flow_state.flow_id,
                        maybe_flow_config_snapshot: success_flow_state.config_snapshot.clone(),
                    },
                    new_head: reset_result.new_head,
                    old_head_maybe: reset_result.old_head,
                })
                .int_err()?,
            });

        self.flow_sensor_dispatcher
            .dispatch_input_flow_success(
                &self.catalog,
                &success_flow_state.flow_binding,
                activation_cause,
            )
            .await
            .int_err()?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
