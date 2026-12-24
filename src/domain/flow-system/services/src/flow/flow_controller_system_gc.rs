// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use chrono::{DateTime, Utc};
use internal_error::InternalError;
use kamu_flow_system::*;
use kamu_resources::NODE_RESOURCE_OWNER;
use kamu_task_system as ts;
use kamu_task_system::TypedTaskKind as _;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn FlowController)]
#[dill::meta(FlowControllerMeta {
    flow_type: FLOW_TYPE_SYSTEM_GC,
})]
pub(crate) struct FlowControllerSystemGC {}

impl FlowControllerSystemGC {
    /// How long the task that stands in for garbage collection takes
    const PLACEHOLDER_DURATION: Duration = Duration::from_secs(20);

    fn ensure_system_scope(flow: &FlowState) -> Result<(), InternalError> {
        if flow.flow_binding.scope.is_system_scope() {
            Ok(())
        } else {
            InternalError::bail("Expecting system flow binding scope for GC dispatcher")
        }
    }
}

#[async_trait::async_trait]
impl FlowController for FlowControllerSystemGC {
    fn flow_type(&self) -> &'static str {
        FLOW_TYPE_SYSTEM_GC
    }

    async fn build_task_logical_plan(
        &self,
        flow: &FlowState,
    ) -> Result<ts::LogicalPlan, InternalError> {
        Self::ensure_system_scope(flow)?;

        // TODO: replace on correct logical plan
        Ok(ts::LogicalPlanProbe {
            dataset_id: None,
            busy_time: Some(Self::PLACEHOLDER_DURATION),
            end_with_outcome: Some(ts::TaskOutcome::Success(ts::TaskResult::empty())),
            fail_planning_with: None,
        }
        .into_logical_plan())
    }

    async fn build_task_request(
        &self,
        flow: &FlowState,
    ) -> Result<Option<FlowTaskRequest>, InternalError> {
        Self::ensure_system_scope(flow)?;

        let spec = ts::ProbeTaskKind::spec(&ts::TaskSpecProbe {
            common: ts::TaskSpecCommon::default(),
            params: ts::ProbeParams {
                duration: Some(Self::PLACEHOLDER_DURATION.into()),
                outcome: Some(ts::ProbeOutcome::Success),
                recoverable: None,
                concurrency_key: None,
            },
        })?;
        Ok(Some(FlowTaskRequest {
            account: NODE_RESOURCE_OWNER.clone(),
            spec: ts::TaskResourceSpecInput::Canonical(spec),
        }))
    }

    async fn propagate_success(
        &self,
        _: &FlowState,
        _: &ts::TaskResult,
        _: DateTime<Utc>,
    ) -> Result<(), SaveError> {
        // No propagation needed for system GC dispatcher
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
