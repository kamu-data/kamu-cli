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
use dill::component;
use internal_error::ResultIntoInternal;
use kamu_flow_system::*;
use kamu_task_system::{TaskID, TaskOutcome};

use crate::FlowCompletionMetrics;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Moves a flow on as its task runs and finishes, whichever task system runs
/// the task
#[component(pub)]
pub(crate) struct FlowTaskProgressService {
    catalog: dill::Catalog,
    flow_event_store: Arc<dyn FlowEventStore>,
    flow_trigger_service: Arc<dyn FlowTriggerService>,
    completion_metrics: Arc<FlowCompletionMetrics>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl FlowTaskProgressService {
    pub(crate) async fn on_task_running(
        &self,
        flow: &mut Flow,
        task_id: TaskID,
        event_time: DateTime<Utc>,
    ) -> Result<(), SaveError> {
        if !flow.on_task_running(event_time, task_id).int_err()? {
            Self::log_ignored_progress(flow, task_id);
            return Ok(());
        }
        flow.save(self.flow_event_store.as_ref()).await
    }

    /// Completes the flow, or plans its next attempt. A completed flow passes
    /// its success on to the flows that depend on it. A cancelled task counts as
    /// cancelling the flow, which also pauses its schedule
    pub(crate) async fn on_task_finished(
        &self,
        flow: &mut Flow,
        task_id: TaskID,
        event_time: DateTime<Utc>,
        outcome: &TaskOutcome,
    ) -> Result<(), SaveError> {
        if !flow
            .on_task_finished(event_time, task_id, outcome.clone())
            .int_err()?
        {
            Self::log_ignored_progress(flow, task_id);
            return Ok(());
        }
        flow.save(self.flow_event_store.as_ref()).await?;

        // The outcome might not be final in case of retrying flows.
        // If the flow is still retrying, await for the result of the next task
        if flow.outcome.is_none() {
            return Ok(());
        }

        if outcome.is_recoverable_failure() {
            tracing::warn!(
                flow_id = %flow.flow_id,
                "Flow has reached a failed state after exhausting all retries"
            );
        } else if outcome.is_failure() {
            tracing::warn!(
                flow_id = %flow.flow_id,
                "Flow has reached a failed state after unrecoverable failure"
            );
        }

        if flow.outcome.as_ref().is_some_and(FlowOutcome::is_aborted) {
            self.flow_trigger_service
                .pause_active_schedule(event_time, &flow.flow_binding)
                .await?;
        }

        // In case of success: propagate success and dispatch sensitive events
        if let Some(task_result) = flow.try_task_result_as_ref()
            && !task_result.is_empty()
        {
            let flow_controller =
                get_flow_controller_from_catalog(&self.catalog, &flow.flow_binding.flow_type)?;

            flow_controller
                .propagate_success(flow, task_result, event_time)
                .await?;
        }

        // Last, as a failure of an earlier step rolls the completion back
        self.completion_metrics.on_flow_finished(flow);
        Ok(())
    }

    fn log_ignored_progress(flow: &Flow, task_id: TaskID) {
        tracing::info!(
            flow_id = %flow.flow_id,
            flow_status = %flow.status(),
            %task_id,
            "Flow ignores repeated or outdated progress of its task"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
