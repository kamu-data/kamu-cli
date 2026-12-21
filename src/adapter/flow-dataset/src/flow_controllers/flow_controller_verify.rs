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

use crate::{DatasetTaskHelper, FLOW_TYPE_DATASET_VERIFY, FlowConfigRuleVerify, FlowScopeDataset};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct FlowControllerVerify {
    dataset_task_helper: DatasetTaskHelper,
}

#[dill::component(pub)]
#[dill::interface(dyn fs::FlowController)]
#[dill::meta(fs::FlowControllerMeta {
    flow_type: FLOW_TYPE_DATASET_VERIFY,
})]
impl FlowControllerVerify {
    pub fn new(dataset_entry_service: Arc<dyn DatasetEntryService>) -> Self {
        Self {
            dataset_task_helper: DatasetTaskHelper::new(dataset_entry_service),
        }
    }
}

impl FlowControllerVerify {
    /// A flow without a rule verifies without a replay
    fn replay_transform(flow: &fs::FlowState) -> Result<bool, InternalError> {
        let maybe_rule = flow
            .config_snapshot
            .as_ref()
            .filter(|snapshot| snapshot.rule_type == FlowConfigRuleVerify::TYPE_ID)
            .map(FlowConfigRuleVerify::from_flow_config)
            .transpose()?;
        Ok(maybe_rule.is_some_and(|rule| rule.replay_transform))
    }
}

#[async_trait::async_trait]
impl fs::FlowController for FlowControllerVerify {
    fn flow_type(&self) -> &'static str {
        FLOW_TYPE_DATASET_VERIFY
    }

    #[tracing::instrument(name = "FlowControllerVerify::build_task_logical_plan", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_logical_plan(
        &self,
        flow: &fs::FlowState,
    ) -> Result<ts::LogicalPlan, InternalError> {
        Ok(ats::LogicalPlanDatasetVerify {
            dataset_id: FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id(),
            replay_transform: Self::replay_transform(flow)?,
        }
        .into_logical_plan())
    }

    #[tracing::instrument(name = "FlowControllerVerify::build_task_resource", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_resource(
        &self,
        flow: &fs::FlowState,
    ) -> Result<Option<fs::FlowTaskResource>, InternalError> {
        let Some(target) = self.dataset_task_helper.resolve_target(flow).await? else {
            return Ok(None);
        };

        Ok(Some(fs::FlowTaskResource {
            account: target.account.clone(),
            spec: ts::TaskResourceSpecInput::Canonical(ts::TaskResourceSpec::Odf(
                odf::metadata::tasks::TaskSpec::Verify(odf::metadata::tasks::TaskSpecVerify {
                    target: Some(target),
                    replay_transform: Some(Self::replay_transform(flow)?),
                    ..odf::metadata::tasks::TaskSpecVerify::default()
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

        Ok(match outcome {
            Outcome::Success(success) => {
                let verify_result =
                    ts::TaskPayload::from_success::<ats::VerifyResultPayload>(success).int_err()?;
                ts::TaskOutcome::Success(
                    ats::TaskResultDatasetVerify { verify_result }.into_task_result(),
                )
            }
            // A verification always has something to report
            Outcome::NoOp(_) => return Err(InternalError::new("A verification did nothing")),
            Outcome::Failed(failed) => {
                ts::TaskOutcome::Failed(ats::TaskErrorDatasetVerify::task_error_of(failed)?)
            }
            Outcome::Cancelled(_) => ts::TaskOutcome::Cancelled,
        })
    }

    /// A verification changes nothing that other flows could react to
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
