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
use kamu_task_system as ts;

use crate::{FlowBinding, FlowSensorActivation, FlowState, ReactiveRule, SaveError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait FlowController: Send + Sync {
    fn flow_type(&self) -> &'static str;

    async fn ensure_flow_sensor(
        &self,
        flow_binding: &FlowBinding,
        _activation: FlowSensorActivation,
        _reactive_rule: ReactiveRule,
    ) -> Result<(), InternalError> {
        tracing::error!(
            "{} does not expect flow sensors, flow_binding: {:?}",
            self.flow_type(),
            flow_binding
        );

        Ok(())
    }

    async fn build_task_logical_plan(
        &self,
        flow: &FlowState,
    ) -> Result<ts::LogicalPlan, InternalError>;

    /// The task of the flow as a `Task` resource, or `None` if it can run only
    /// in the legacy task system
    async fn build_task_request(
        &self,
        flow: &FlowState,
    ) -> Result<Option<FlowTaskRequest>, InternalError>;

    /// The outcome of a [task built as a resource](Self::build_task_request)
    /// as the flow records it. A controller whose tasks have typed results or
    /// errors converts them here
    async fn map_task_outcome(
        &self,
        _flow: &FlowState,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> Result<ts::TaskOutcome, InternalError> {
        use odf::metadata::tasks::TaskOutcome as Outcome;

        Ok(match outcome {
            Outcome::Success(_) | Outcome::NoOp(_) => {
                ts::TaskOutcome::Success(ts::TaskResult::empty())
            }
            Outcome::Failed(failed) => ts::TaskOutcome::Failed(failed.into()),
            Outcome::Cancelled(_) => ts::TaskOutcome::Cancelled,
        })
    }

    /// Passes the success on to the flows that depend on it. Fails with a
    /// concurrent modification when one of those changed meanwhile
    async fn propagate_success(
        &self,
        success_flow_state: &FlowState,
        task_result: &ts::TaskResult,
        finish_time: DateTime<Utc>,
    ) -> Result<(), SaveError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The `Task` resource to create for a flow
#[derive(Debug, Clone)]
pub struct FlowTaskRequest {
    /// The account the task belongs to: the one owning its target, for a task
    /// that has a target
    pub account: odf::ResourceOwnerHandle,
    pub spec: ts::TaskResourceSpecInput,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn get_flow_controller_from_catalog(
    target_catalog: &dill::Catalog,
    flow_type: &str,
) -> Result<Arc<dyn FlowController>, InternalError> {
    // Find a controller for this flow type in dependency catalog
    target_catalog
        .builders_for_with_meta::<dyn FlowController, _>(|meta: &FlowControllerMeta| {
            meta.flow_type == flow_type
        })
        .next()
        .map(|builder| builder.get(target_catalog))
        .transpose()
        .int_err()?
        .ok_or_else(|| {
            InternalError::new(format!("Flow controller for type '{flow_type}' not found"))
        })
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct FlowControllerMeta {
    pub flow_type: &'static str,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const FLOW_TYPE_SYSTEM_GC: &str = "dev.kamu.flow.system.gc";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
