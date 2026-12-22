// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use kamu_task_system::{TaskError, TaskID, TaskOutcome};

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type FlowEventStoreStatic = dyn FlowEventStore + 'static;

#[derive(Aggregate, Debug)]
pub struct Flow(Aggregate<FlowState, FlowEventStoreStatic>);

impl Flow {
    /// Creates a flow
    pub fn new(
        now: DateTime<Utc>,
        flow_id: FlowID,
        flow_binding: FlowBinding,
        activation_cause: FlowActivationCause,
        config_snapshot: Option<FlowConfigurationRule>,
        retry_policy: Option<RetryPolicy>,
    ) -> Self {
        Self(
            Aggregate::new(
                flow_id,
                FlowEventInitiated {
                    event_time: now,
                    flow_id,
                    flow_binding,
                    activation_cause,
                    config_snapshot,
                    retry_policy,
                },
            )
            .unwrap(),
        )
    }

    /// Define start condition to indicate the relevant reason of waiting
    pub fn set_relevant_start_condition(
        &mut self,
        now: DateTime<Utc>,
        start_condition: FlowStartCondition,
    ) -> Result<(), ProjectionError<FlowState>> {
        if self.start_condition != Some(start_condition) {
            let event = FlowEventStartConditionUpdated {
                event_time: now,
                flow_id: self.flow_id,
                flow_binding: self.flow_binding.clone(),
                start_condition,
                last_activation_cause_index: self.activation_causes.len(),
            };
            self.apply(event)
        } else {
            Ok(())
        }
    }

    /// Define config snapshot
    pub fn modify_config_snapshot(
        &mut self,
        now: DateTime<Utc>,
        config_snapshot: FlowConfigurationRule,
    ) -> Result<(), ProjectionError<FlowState>> {
        let event = FlowConfigSnapshotModified {
            event_time: now,
            flow_id: self.flow_id,
            flow_binding: self.flow_binding.clone(),
            config_snapshot,
        };
        self.apply(event)
    }

    /// Follows a configuration change until the first task is formed. A flow
    /// requested on demand keeps its rule, as the request may have forced it
    pub fn apply_configuration(
        &mut self,
        now: DateTime<Utc>,
        rule: FlowConfigurationRule,
        retry_policy: Option<RetryPolicy>,
    ) -> Result<(), ProjectionError<FlowState>> {
        if !self.task_ids.is_empty() {
            return Ok(());
        }

        if !self.is_requested_on_demand() && self.config_snapshot.as_ref() != Some(&rule) {
            self.modify_config_snapshot(now, rule)?;
        }

        if self.retry_policy != retry_policy {
            let event = FlowEventRetryPolicyModified {
                event_time: now,
                flow_id: self.flow_id,
                flow_binding: self.flow_binding.clone(),
                retry_policy,
            };
            self.apply(event)?;
        }

        Ok(())
    }

    /// Add extra activation cause, if it's unique
    pub fn add_activation_cause_if_unique(
        &mut self,
        now: DateTime<Utc>,
        activation_cause: FlowActivationCause,
    ) -> Result<bool, ProjectionError<FlowState>> {
        if activation_cause.is_unique_vs(&self.activation_causes)
            && activation_cause.is_unique_vs(&self.late_activation_causes)
        {
            let event = FlowEventActivationCauseAdded {
                event_time: now,
                flow_id: self.flow_id,
                flow_binding: self.flow_binding.clone(),
                activation_cause,
            };
            self.apply(event)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Indicate flow is scheduled for activation at particular time
    pub fn schedule_for_activation(
        &mut self,
        now: DateTime<Utc>,
        scheduled_for_activation_at: DateTime<Utc>,
    ) -> Result<(), ProjectionError<FlowState>> {
        let event = FlowEventScheduledForActivation {
            event_time: now,
            flow_id: self.flow_id,
            flow_binding: self.flow_binding.clone(),
            scheduled_for_activation_at,
        };
        self.apply(event)?;
        Ok(())
    }

    /// Attaches a scheduled task
    pub fn on_task_scheduled(
        &mut self,
        now: DateTime<Utc>,
        task_id: TaskID,
        task_resource_id: Option<odf::ResourceID>,
    ) -> Result<(), ProjectionError<FlowState>> {
        let event = FlowEventTaskScheduled {
            event_time: now,
            flow_id: self.flow_id,
            flow_binding: self.flow_binding.clone(),
            task_id,
            task_resource_id,
        };
        self.apply(event)
    }

    /// Task running. Returns `false`, changing nothing, if the flow already
    /// knows or no longer waits for this task
    pub fn on_task_running(
        &mut self,
        now: DateTime<Utc>,
        task_id: TaskID,
    ) -> Result<bool, ProjectionError<FlowState>> {
        let is_running_already =
            self.awaited_task_id() == Some(task_id) && self.timing.running_since.is_some();
        if is_running_already || self.is_past_task(task_id) {
            return Ok(false);
        }

        let event = FlowEventTaskRunning {
            event_time: now,
            flow_id: self.flow_id,
            flow_binding: self.flow_binding.clone(),
            task_id,
        };
        self.apply(event)?;
        Ok(true)
    }

    /// Task finished, which it may do without having run. Returns `false`,
    /// changing nothing, if the flow no longer waits for this task
    pub fn on_task_finished(
        &mut self,
        now: DateTime<Utc>,
        task_id: TaskID,
        task_outcome: TaskOutcome,
    ) -> Result<bool, ProjectionError<FlowState>> {
        if self.is_past_task(task_id) {
            return Ok(false);
        }

        // Compute if there will be a next attempt and when
        let next_attempt_at = if task_outcome.is_recoverable_failure()
            && let Some(retry_policy) = &self.retry_policy
        {
            retry_policy.next_attempt_at(u32::try_from(self.task_ids.len()).unwrap(), now)
        } else {
            None
        };

        self.apply(FlowEventTaskFinished {
            event_time: now,
            flow_id: self.flow_id,
            flow_binding: self.flow_binding.clone(),
            task_id,
            task_outcome,
            next_attempt_at,
        })?;

        // Auto-submit Completed event if the outcome is final and not Aborted
        if let Some(outcome) = self.outcome.as_ref()
            && !outcome.is_aborted()
        {
            self.apply(FlowEventCompleted {
                event_time: now,
                flow_id: self.flow_id,
                flow_binding: self.flow_binding.clone(),
                outcome: outcome.clone(),
                late_activation_causes: self.late_activation_causes.clone(),
            })?;
        }

        Ok(true)
    }

    /// Fails the flow before it has a task to wait for, as when the task the
    /// flow needs cannot be created
    pub fn fail_before_task(
        &mut self,
        now: DateTime<Utc>,
        error: TaskError,
    ) -> Result<(), ProjectionError<FlowState>> {
        self.apply(FlowEventCompleted {
            event_time: now,
            flow_id: self.flow_id,
            flow_binding: self.flow_binding.clone(),
            outcome: FlowOutcome::Failed(error),
            late_activation_causes: self.late_activation_causes.clone(),
        })
    }

    /// Whether the flow has moved on from the task: it has its outcome, a newer
    /// task, or the finish of this one. A task it never scheduled is no such
    /// case, and is left for the projection to reject
    fn is_past_task(&self, task_id: TaskID) -> bool {
        self.task_ids.contains(&task_id) && self.awaited_task_id() != Some(task_id)
    }

    /// Abort flow
    pub fn abort(&mut self, now: DateTime<Utc>) -> Result<(), ProjectionError<FlowState>> {
        if !self
            .outcome
            .as_ref()
            .is_some_and(|outcome| matches!(outcome, FlowOutcome::Aborted))
        {
            let event = FlowEventAborted {
                event_time: now,
                flow_id: self.flow_id,
                flow_binding: self.flow_binding.clone(),
            };
            self.apply(event)
        } else {
            Ok(())
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use chrono::TimeDelta;
    use event_sourcing::Projection;
    use kamu_task_system::{TaskError, TaskResult};

    use super::*;

    #[test]
    fn test_progress_the_flow_is_past_changes_nothing() {
        let success = TaskOutcome::Success(TaskResult::empty());

        let mut running = flow_with_first_task();
        assert!(running.on_task_running(at(1), first_task()).unwrap());
        assert!(!running.on_task_running(at(2), first_task()).unwrap());
        assert_eq!(running.timing.running_since, Some(at(1)));

        let mut retrying = running;
        assert!(finish(&mut retrying, first_task(), recoverable_failure()));
        assert_past(&mut retrying, first_task(), FlowStatus::Retrying);

        let mut with_second_task = retrying;
        schedule_task(&mut with_second_task, second_task());
        assert_past(&mut with_second_task, first_task(), FlowStatus::Retrying);

        let mut completed = with_second_task;
        assert!(finish(&mut completed, second_task(), success));
        assert_past(&mut completed, second_task(), FlowStatus::Finished);

        let mut aborted = flow_with_first_task();
        aborted.abort(at(1)).unwrap();
        assert_past(&mut aborted, first_task(), FlowStatus::Finished);
    }

    #[test]
    fn test_task_may_finish_without_running() {
        let error = TaskError::empty_unrecoverable();
        let cases = [
            (
                TaskOutcome::Success(TaskResult::empty()),
                FlowOutcome::Success(TaskResult::empty()),
            ),
            (
                TaskOutcome::Failed(error.clone()),
                FlowOutcome::Failed(error),
            ),
            (TaskOutcome::Cancelled, FlowOutcome::Aborted),
        ];

        for (task_outcome, flow_outcome) in cases {
            let mut flow = flow_with_first_task();
            assert!(finish(&mut flow, first_task(), recoverable_failure()));
            assert_eq!(flow.status(), FlowStatus::Retrying);

            schedule_task(&mut flow, second_task());
            assert!(finish(&mut flow, second_task(), task_outcome));

            assert_eq!(flow.outcome, Some(flow_outcome));
            assert_eq!(flow.timing.running_since, None);
            assert_eq!(flow.start_condition, None);
        }
    }

    #[test]
    fn test_progress_of_a_task_never_scheduled_is_an_error() {
        let mut flow = flow_with_first_task();
        assert_matches!(flow.on_task_running(at(1), second_task()), Err(_));
        flow.on_task_running(at(1), first_task()).unwrap();

        assert_matches!(flow.on_task_running(at(2), second_task()), Err(_));
        assert_matches!(
            flow.on_task_finished(at(2), second_task(), TaskOutcome::Cancelled),
            Err(_)
        );
    }

    #[test]
    fn test_stored_history_may_hold_a_repeated_run() {
        let mut flow = flow_with_first_task();
        flow.on_task_running(at(1), first_task()).unwrap();

        let repeated = FlowEventTaskRunning {
            event_time: at(2),
            flow_id: flow.flow_id,
            flow_binding: flow.flow_binding.clone(),
            task_id: first_task(),
        };
        let state = FlowState::apply(Some((*flow).clone()), repeated.into()).unwrap();

        assert_eq!(state.timing.running_since, Some(at(2)));
    }

    fn first_task() -> TaskID {
        TaskID::new(1)
    }

    fn second_task() -> TaskID {
        TaskID::new(2)
    }

    fn at(minutes: i64) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH + TimeDelta::minutes(minutes)
    }

    fn recoverable_failure() -> TaskOutcome {
        TaskOutcome::Failed(TaskError::empty_recoverable())
    }

    /// A flow that retries once, waiting for its first task to run
    fn flow_with_first_task() -> Flow {
        let mut flow = Flow::new(
            at(0),
            FlowID::new(1),
            FlowBinding::new("dev.kamu.flow.test", FlowScope::make_system_scope()),
            FlowActivationCause::AutoPolling(FlowActivationCauseAutoPolling {
                activation_time: at(0),
            }),
            None,
            Some(RetryPolicy::new(1, 0, RetryBackoffType::Fixed)),
        );
        flow.schedule_for_activation(at(0), at(0)).unwrap();
        schedule_task(&mut flow, first_task());
        flow
    }

    fn schedule_task(flow: &mut Flow, task_id: TaskID) {
        let executor = FlowStartCondition::Executor(FlowStartConditionExecutor { task_id });
        flow.set_relevant_start_condition(at(0), executor).unwrap();
        flow.on_task_scheduled(at(0), task_id, None).unwrap();
    }

    fn finish(flow: &mut Flow, task_id: TaskID, outcome: TaskOutcome) -> bool {
        flow.on_task_finished(at(3), task_id, outcome).unwrap()
    }

    /// Neither a run nor a finish of the task is recorded any more
    fn assert_past(flow: &mut Flow, task_id: TaskID, status: FlowStatus) {
        let timing = flow.timing;
        assert!(!flow.on_task_running(at(9), task_id).unwrap());
        assert!(!finish(flow, task_id, TaskOutcome::Cancelled));
        assert_eq!(flow.status(), status);
        assert_eq!(flow.timing, timing);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
