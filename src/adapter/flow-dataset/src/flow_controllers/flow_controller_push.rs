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
use kamu_datasets::DatasetEntryService;
use kamu_flow_system as fs;
use kamu_task_system as ts;

use crate::{DatasetTaskHelper, FLOW_TYPE_DATASET_PUSH, FlowConfigRulePush, FlowScopeDataset};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Pushes a dataset to a remote one, when someone asks for it. The flow has
/// no stored configuration: each run brings its rule
pub struct FlowControllerPush {
    dataset_task_helper: DatasetTaskHelper,
}

#[dill::component(pub)]
#[dill::interface(dyn fs::FlowController)]
#[dill::meta(fs::FlowControllerMeta {
    flow_type: FLOW_TYPE_DATASET_PUSH,
})]
impl FlowControllerPush {
    pub fn new(dataset_entry_service: Arc<dyn DatasetEntryService>) -> Self {
        Self {
            dataset_task_helper: DatasetTaskHelper::new(dataset_entry_service),
        }
    }
}

impl FlowControllerPush {
    fn rule(flow: &fs::FlowState) -> Result<FlowConfigRulePush, InternalError> {
        let snapshot = flow
            .config_snapshot
            .as_ref()
            .filter(|snapshot| snapshot.rule_type == FlowConfigRulePush::TYPE_ID)
            .ok_or_else(|| InternalError::new("A push flow has no destination"))?;
        FlowConfigRulePush::from_flow_config(snapshot)
    }
}

#[async_trait::async_trait]
impl fs::FlowController for FlowControllerPush {
    fn flow_type(&self) -> &'static str {
        FLOW_TYPE_DATASET_PUSH
    }

    #[tracing::instrument(name = "FlowControllerPush::build_task_logical_plan", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_logical_plan(
        &self,
        flow: &fs::FlowState,
    ) -> Result<ts::LogicalPlan, InternalError> {
        let rule = Self::rule(flow)?;
        Ok(ats::LogicalPlanDatasetPush {
            dataset_id: FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id(),
            destination: rule.destination,
            force: rule.force,
            create_if_not_exists: rule.create_if_not_exists,
        }
        .into_logical_plan())
    }

    #[tracing::instrument(name = "FlowControllerPush::build_task_resource", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_resource(
        &self,
        flow: &fs::FlowState,
    ) -> Result<Option<fs::FlowTaskResource>, InternalError> {
        let Some(target) = self.dataset_task_helper.resolve_target(flow).await? else {
            return Ok(None);
        };
        let rule = Self::rule(flow)?;

        Ok(Some(fs::FlowTaskResource {
            account: target.account.clone(),
            spec: ts::TaskResourceSpecInput::Canonical(ts::TaskResourceSpec::Odf(
                odf::metadata::tasks::TaskSpec::SyncTo(odf::metadata::tasks::TaskSpecSyncTo {
                    name: None,
                    target: Some(target),
                    service_account: None,
                    on_no_op: None,
                    on_failure: None,
                    destination: rule.destination,
                    force: Some(rule.force),
                    create_if_not_exists: Some(rule.create_if_not_exists),
                }),
            )),
        }))
    }

    async fn map_task_outcome(
        &self,
        _flow: &fs::FlowState,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> Result<ts::TaskOutcome, InternalError> {
        use odf::metadata::tasks::TaskOutcome as Outcome;

        let pushed = |sync_result| {
            ts::TaskOutcome::Success(ats::TaskResultDatasetPush { sync_result }.into_task_result())
        };
        Ok(match outcome {
            Outcome::Success(success) => pushed(Some(
                ts::TaskPayload::from_success::<ats::SyncResultPayload>(success).int_err()?,
            )),
            Outcome::NoOp(_) => pushed(None),
            Outcome::Failed(failed) => {
                ts::TaskOutcome::Failed(ts::TaskError::general(failed.message, failed.recoverable))
            }
            Outcome::Cancelled(_) => ts::TaskOutcome::Cancelled,
        })
    }

    /// A push changes nothing on this node that other flows could react to
    async fn propagate_success(
        &self,
        _success_flow_state: &fs::FlowState,
        _task_result: &ts::TaskResult,
        _finish_time: DateTime<Utc>,
    ) -> Result<(), InternalError> {
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
