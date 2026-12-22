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
use kamu_core::CompactionResult;
use kamu_datasets::DatasetEntryService;
use kamu_flow_system as fs;
use kamu_task_system as ts;

use crate::{
    DatasetResourceUpdateDetails,
    DatasetUpdateTaskHelper,
    FLOW_TYPE_DATASET_COMPACT,
    FlowConfigRuleCompact,
    FlowScopeDataset,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct FlowControllerCompact {
    catalog: dill::Catalog,
    flow_sensor_dispatcher: Arc<dyn fs::FlowSensorDispatcher>,
    dataset_entry_service: Arc<dyn DatasetEntryService>,
}

#[dill::component(pub)]
#[dill::interface(dyn fs::FlowController)]
#[dill::meta(fs::FlowControllerMeta {
    flow_type: FLOW_TYPE_DATASET_COMPACT,
})]
impl FlowControllerCompact {
    pub fn new(
        catalog: dill::Catalog,
        flow_sensor_dispatcher: Arc<dyn fs::FlowSensorDispatcher>,
        dataset_entry_service: Arc<dyn DatasetEntryService>,
    ) -> Self {
        Self {
            catalog,
            flow_sensor_dispatcher,
            dataset_entry_service,
        }
    }
}

#[async_trait::async_trait]
impl fs::FlowController for FlowControllerCompact {
    fn flow_type(&self) -> &'static str {
        FLOW_TYPE_DATASET_COMPACT
    }

    #[tracing::instrument(name = "FlowControllerCompact::build_task_logical_plan", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_logical_plan(
        &self,
        flow: &fs::FlowState,
    ) -> Result<ts::LogicalPlan, InternalError> {
        let dataset_id = FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id();

        let maybe_rule = FlowConfigRuleCompact::of_flow(flow)?;

        Ok(ats::LogicalPlanDatasetHardCompact {
            dataset_id,
            max_slice_size: maybe_rule
                .as_ref()
                .map(FlowConfigRuleCompact::max_slice_size),
            max_slice_records: maybe_rule
                .as_ref()
                .map(FlowConfigRuleCompact::max_slice_records),
        }
        .into_logical_plan())
    }

    #[tracing::instrument(name = "FlowControllerCompact::build_task_request", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_request(
        &self,
        flow: &fs::FlowState,
    ) -> Result<Option<fs::FlowTaskRequest>, InternalError> {
        let Some(target) = FlowScopeDataset::new(&flow.flow_binding.scope)
            .resolve_handle(self.dataset_entry_service.as_ref())
            .await?
        else {
            return Ok(None);
        };
        let maybe_rule = FlowConfigRuleCompact::of_flow(flow)?;

        Ok(Some(fs::FlowTaskRequest {
            account: target.account.clone(),
            spec: ts::TaskResourceSpecInput::Canonical(ts::TaskResourceSpec::Odf(
                odf::metadata::tasks::TaskSpec::Compaction(
                    odf::metadata::tasks::TaskSpecCompaction {
                        target: Some(target),
                        max_slice_size: maybe_rule
                            .as_ref()
                            .map(|rule| rule.max_slice_size().into()),
                        max_slice_records: maybe_rule
                            .as_ref()
                            .map(FlowConfigRuleCompact::max_slice_records),
                        ..odf::metadata::tasks::TaskSpecCompaction::default()
                    },
                ),
            )),
        }))
    }

    async fn map_task_outcome(
        &self,
        flow: &fs::FlowState,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> Result<ts::TaskOutcome, InternalError> {
        use odf::metadata::tasks::TaskOutcome as Outcome;

        let result = match outcome {
            Outcome::Success(success) => {
                ts::TaskPayload::from_success::<ats::CompactionResultPayload>(success)
                    .int_err()?
                    .chain
                    .into()
            }
            Outcome::NoOp(_) => CompactionResult::NothingToDo,
            Outcome::Failed(failed) => {
                return Ok(ts::TaskOutcome::Failed(
                    DatasetUpdateTaskHelper::map_failure(flow, failed)?,
                ));
            }
            Outcome::Cancelled(_) => return Ok(ts::TaskOutcome::Cancelled),
        };
        Ok(ts::TaskOutcome::Success(
            ats::TaskResultDatasetHardCompact {
                compaction_result: result,
            }
            .into_task_result(),
        ))
    }

    #[tracing::instrument(name = "FlowControllerCompact::propagate_success", skip_all, fields(flow_id = %success_flow_state.flow_id))]
    async fn propagate_success(
        &self,
        success_flow_state: &fs::FlowState,
        task_result: &ts::TaskResult,
        finish_time: DateTime<Utc>,
    ) -> Result<(), InternalError> {
        let compact_compaction_result =
            ats::TaskResultDatasetHardCompact::from_task_result(task_result)
                .int_err()?
                .compaction_result;

        match compact_compaction_result {
            CompactionResult::NothingToDo => {
                // No compaction was performed, no propagation needed
                tracing::debug!(flow_id=%success_flow_state.flow_id, "No compaction performed, skipping propagation");
                return Ok(());
            }
            CompactionResult::Success {
                old_head,
                new_head,
                old_num_blocks: _,
                new_num_blocks: _,
            } => {
                let dataset_id =
                    FlowScopeDataset::new(&success_flow_state.flow_binding.scope).dataset_id();

                tracing::debug!(flow_id=%success_flow_state.flow_id, %dataset_id, "Compaction successful, propagating changes");

                let activation_cause = DatasetResourceUpdateDetails::upstream_flow_cause(
                    success_flow_state,
                    fs::ResourceChanges::Breaking,
                    Some(old_head),
                    new_head,
                    finish_time,
                )?;

                // Trigger transform flows via sensors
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
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
