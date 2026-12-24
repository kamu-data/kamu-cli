// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use kamu_task_system::{self as ts};

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct FlowState {
    /// Unique flow identifier
    pub flow_id: FlowID,
    /// Flow binding
    pub flow_binding: FlowBinding,
    /// Activation causes
    pub activation_causes: Vec<FlowActivationCause>,
    /// Activation causes that arrived after the task was formed
    pub late_activation_causes: Vec<FlowActivationCause>,
    /// Start condition (if defined)
    pub start_condition: Option<FlowStartCondition>,
    /// Timing records
    pub timing: FlowTimingRecords,
    /// Associated task IDs
    pub task_ids: Vec<ts::TaskID>,
    /// The `Task` resource running the last of the tasks, or `None` if that one
    /// is a legacy task
    pub last_task_resource_id: Option<odf::ResourceID>,
    /// Flow outcome
    pub outcome: Option<FlowOutcome>,
    /// Flow config snapshot on the moment when flow was initiated
    pub config_snapshot: Option<FlowConfigurationRule>,
    /// Retry policy used
    pub retry_policy: Option<RetryPolicy>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct FlowTimingRecords {
    /// First task scheduled; unlike the planned activation time, never moved
    /// by manual runs, batching or retries
    pub first_activated_at: Option<DateTime<Utc>>,
    /// Planned activation time of the next attempt; moved by manual runs,
    /// batching and retries
    pub scheduled_for_activation_at: Option<DateTime<Utc>>,
    /// Task scheduled and waiting for execution since time
    pub awaiting_executor_since: Option<DateTime<Utc>>,
    /// Started running at time
    pub running_since: Option<DateTime<Utc>>,
    /// Finish time of the last attempt
    pub last_attempt_finished_at: Option<DateTime<Utc>>,
    /// Flow completion time
    pub completed_at: Option<DateTime<Utc>>,
}

impl FlowState {
    /// A flow just initiated by polling
    #[cfg(feature = "testing")]
    pub fn new_test(flow_binding: FlowBinding) -> Self {
        let now = Utc::now();
        let initiated = FlowEventInitiated {
            event_time: now,
            flow_id: FlowID::new(1),
            flow_binding,
            activation_cause: FlowActivationCause::AutoPolling(FlowActivationCauseAutoPolling {
                activation_time: now,
            }),
            config_snapshot: None,
            retry_policy: None,
        };
        Self::apply(None, initiated.into()).unwrap()
    }

    /// Nothing but the schedule asked for this flow
    pub fn is_activated_by_schedule_only(&self) -> bool {
        self.activation_causes
            .iter()
            .all(FlowActivationCause::is_auto_polling)
    }

    /// Someone asked to run this flow by hand, or it continues an ingest that
    /// has more to fetch: such a flow runs as soon as throttling allows, and
    /// may carry a configuration rule of its own
    pub fn is_requested_on_demand(&self) -> bool {
        self.activation_causes
            .iter()
            .any(FlowActivationCause::is_on_demand)
    }

    /// Extract primary activation cause
    pub fn primary_activation_cause(&self) -> &FlowActivationCause {
        // At least 1 cause is initially defined for sure
        self.activation_causes.first().unwrap()
    }

    /// Computes status
    pub fn status(&self) -> FlowStatus {
        if self.outcome.is_some() {
            FlowStatus::Finished
        } else if self.timing.last_attempt_finished_at.is_some() {
            FlowStatus::Retrying
        } else if self.timing.running_since.is_some() {
            FlowStatus::Running
        } else {
            FlowStatus::Waiting
        }
    }

    /// The latest task, if the flow still waits for it to finish
    pub fn awaited_task_id(&self) -> Option<ts::TaskID> {
        if self.outcome.is_none() && self.timing.awaiting_executor_since.is_some() {
            self.task_ids.last().copied()
        } else {
            None
        }
    }

    pub fn try_task_result_as_ref(&self) -> Option<&ts::TaskResult> {
        self.outcome
            .as_ref()
            .and_then(|outcome| outcome.try_task_result_as_ref())
    }

    pub fn get_reactive_data_increment(
        &self,
        last_activation_cause_index: usize,
    ) -> ResourceDataChanges {
        // Start from zero increment
        let mut total_increment = ResourceDataChanges::default();

        // For each dataset activation cause, add accumulated changes since the initial
        let last_activation_cause_index =
            last_activation_cause_index.min(self.activation_causes.len().saturating_sub(1));
        for activation_cause in &self.activation_causes[0..=last_activation_cause_index] {
            if let FlowActivationCause::ResourceUpdate(update_cause) = activation_cause
                && let ResourceChanges::NewData(changes) = update_cause.changes
            {
                total_increment += ResourceDataChanges {
                    blocks_added: changes.blocks_added,
                    records_added: changes.records_added,
                    new_watermark: changes.new_watermark,
                };
            }
        }

        total_increment
    }
}

impl Projection for FlowState {
    type Query = FlowID;
    type Event = FlowEvent;

    fn apply(state: Option<Self>, event: Self::Event) -> Result<Self, ProjectionError<Self>> {
        use FlowEvent as E;

        match (state, event) {
            (None, event) => match event {
                E::Initiated(FlowEventInitiated {
                    event_time: _,
                    flow_id,
                    flow_binding,
                    activation_cause,
                    config_snapshot,
                    retry_policy,
                }) => Ok(Self {
                    flow_id,
                    flow_binding,
                    activation_causes: vec![activation_cause],
                    late_activation_causes: vec![],
                    start_condition: None,
                    timing: FlowTimingRecords {
                        first_activated_at: None,
                        scheduled_for_activation_at: None,
                        awaiting_executor_since: None,
                        running_since: None,
                        last_attempt_finished_at: None,
                        completed_at: None,
                    },
                    task_ids: vec![],
                    last_task_resource_id: None,
                    config_snapshot,
                    outcome: None,
                    retry_policy,
                }),
                E::StartConditionUpdated(_)
                | E::ConfigSnapshotModified(_)
                | E::RetryPolicyModified(_)
                | E::ActivationCauseAdded(_)
                | E::ScheduledForActivation(_)
                | E::TaskScheduled(_)
                | E::TaskRunning(_)
                | E::TaskFinished(_)
                | E::Completed(_)
                | E::Aborted(_) => Err(ProjectionError::new(None, event)),
            },

            (Some(s), event) => {
                debug_assert_eq!(s.flow_id, event.flow_id());
                debug_assert_eq!(s.flow_binding, *event.flow_binding());

                match event {
                    E::Initiated(_) => Err(ProjectionError::new(Some(s), event)),

                    E::StartConditionUpdated(FlowEventStartConditionUpdated {
                        event_time,
                        start_condition,
                        ..
                    }) => {
                        if s.outcome.is_some() || s.timing.awaiting_executor_since.is_some() {
                            Err(ProjectionError::new(Some(s), event))
                        } else {
                            let timing = if let FlowStartCondition::Executor(_) = &start_condition {
                                FlowTimingRecords {
                                    awaiting_executor_since: Some(event_time),
                                    ..s.timing
                                }
                            } else {
                                s.timing
                            };

                            Ok(FlowState {
                                start_condition: Some(start_condition),
                                timing,
                                ..s
                            })
                        }
                    }

                    E::ConfigSnapshotModified(FlowConfigSnapshotModified {
                        config_snapshot,
                        ..
                    }) => Ok(FlowState {
                        config_snapshot: Some(config_snapshot),
                        ..s
                    }),

                    E::RetryPolicyModified(FlowEventRetryPolicyModified {
                        retry_policy, ..
                    }) => {
                        if s.outcome.is_some() || !s.task_ids.is_empty() {
                            Err(ProjectionError::new(Some(s), event))
                        } else {
                            Ok(FlowState { retry_policy, ..s })
                        }
                    }

                    E::ActivationCauseAdded(FlowEventActivationCauseAdded {
                        ref activation_cause,
                        ..
                    }) => {
                        if s.outcome.is_some() {
                            Err(ProjectionError::new(Some(s), event))
                        } else if !s.task_ids.is_empty() {
                            let mut late_activation_causes = s.late_activation_causes;
                            late_activation_causes.push(activation_cause.clone());
                            Ok(FlowState {
                                late_activation_causes,
                                ..s
                            })
                        } else {
                            let mut activation_causes = s.activation_causes;
                            activation_causes.push(activation_cause.clone());
                            Ok(FlowState {
                                activation_causes,
                                ..s
                            })
                        }
                    }

                    E::ScheduledForActivation(FlowEventScheduledForActivation {
                        scheduled_for_activation_at,
                        ..
                    }) => {
                        if s.outcome.is_some() || s.timing.awaiting_executor_since.is_some() {
                            Err(ProjectionError::new(Some(s), event))
                        } else {
                            Ok(FlowState {
                                timing: FlowTimingRecords {
                                    first_activated_at: s.timing.first_activated_at,
                                    scheduled_for_activation_at: Some(scheduled_for_activation_at),
                                    awaiting_executor_since: None,
                                    running_since: None,
                                    last_attempt_finished_at: None,
                                    completed_at: None,
                                },
                                ..s
                            })
                        }
                    }

                    E::TaskScheduled(FlowEventTaskScheduled {
                        event_time,
                        task_id,
                        task_resource_id,
                        ..
                    }) => {
                        if s.outcome.is_some() || s.timing.scheduled_for_activation_at.is_none() {
                            Err(ProjectionError::new(Some(s), event))
                        } else {
                            let mut task_ids = s.task_ids;
                            task_ids.push(task_id);
                            Ok(FlowState {
                                task_ids,
                                last_task_resource_id: task_resource_id,
                                timing: FlowTimingRecords {
                                    first_activated_at: s
                                        .timing
                                        .first_activated_at
                                        .or(Some(event_time)),
                                    ..s.timing
                                },
                                ..s
                            })
                        }
                    }

                    E::TaskRunning(FlowEventTaskRunning {
                        event_time,
                        task_id,
                        ..
                    }) => {
                        if s.outcome.is_some()
                            || !s.task_ids.contains(&task_id)
                            || s.timing.awaiting_executor_since.is_none()
                        {
                            Err(ProjectionError::new(Some(s), event))
                        } else {
                            Ok(FlowState {
                                timing: FlowTimingRecords {
                                    running_since: Some(event_time),
                                    last_attempt_finished_at: None, // Reset for case of retry
                                    ..s.timing
                                },
                                start_condition: None,
                                ..s
                            })
                        }
                    }

                    E::TaskFinished(FlowEventTaskFinished {
                        event_time,
                        task_id,
                        ref task_outcome,
                        next_attempt_at,
                        ..
                    }) => {
                        if !s.task_ids.contains(&task_id)
                            || s.timing.awaiting_executor_since.is_none()
                        {
                            Err(ProjectionError::new(Some(s), event))
                        } else if s.outcome.is_some() {
                            // Ignore for idempotence motivation
                            Ok(s)
                        } else {
                            let timing = FlowTimingRecords {
                                last_attempt_finished_at: Some(event_time),
                                ..s.timing
                            };
                            // The start condition is still set if the task never ran
                            let s = FlowState {
                                start_condition: None,
                                ..s
                            };
                            match task_outcome {
                                ts::TaskOutcome::Success(task_result) => Ok(FlowState {
                                    outcome: Some(FlowOutcome::Success(task_result.clone())),
                                    timing,
                                    ..s
                                }),
                                ts::TaskOutcome::Cancelled => Ok(FlowState {
                                    outcome: Some(FlowOutcome::Aborted),
                                    timing,
                                    ..s
                                }),
                                ts::TaskOutcome::Failed(error) => {
                                    // Retry logic - don't set outcome yet
                                    if let Some(next_attempt_at) = next_attempt_at {
                                        Ok(FlowState {
                                            timing: FlowTimingRecords {
                                                first_activated_at: s.timing.first_activated_at,
                                                // Next task will have to be scheduled
                                                awaiting_executor_since: None,
                                                // No longer running
                                                running_since: None,
                                                // Keep finished time to distinguish Retrying status
                                                last_attempt_finished_at: timing
                                                    .last_attempt_finished_at,
                                                // The scheduling time is defined via retry policy
                                                scheduled_for_activation_at: Some(next_attempt_at),
                                                // Definitely not completed yet
                                                completed_at: None,
                                            },
                                            ..s
                                        })
                                    } else {
                                        Ok(FlowState {
                                            outcome: Some(FlowOutcome::Failed(error.clone())),
                                            timing,
                                            ..s
                                        })
                                    }
                                }
                            }
                        }
                    }

                    E::Completed(FlowEventCompleted {
                        event_time,
                        ref outcome,
                        ..
                    }) => {
                        if let Some(own_outcome) = &s.outcome {
                            if let FlowOutcome::Aborted = own_outcome {
                                Err(ProjectionError::new(Some(s), event))
                            } else {
                                let timing = FlowTimingRecords {
                                    completed_at: Some(event_time),
                                    ..s.timing
                                };
                                Ok(FlowState { timing, ..s })
                            }
                        } else if let FlowOutcome::Failed(_) = outcome
                            && s.timing.awaiting_executor_since.is_none()
                        {
                            // Failed before it had a task to wait for
                            Ok(FlowState {
                                outcome: Some(outcome.clone()),
                                timing: FlowTimingRecords {
                                    scheduled_for_activation_at: None,
                                    last_attempt_finished_at: Some(event_time),
                                    completed_at: Some(event_time),
                                    ..s.timing
                                },
                                start_condition: None,
                                ..s
                            })
                        } else {
                            Err(ProjectionError::new(Some(s), event))
                        }
                    }

                    E::Aborted(FlowEventAborted { event_time, .. }) => {
                        if let Some(outcome) = &s.outcome {
                            if let FlowOutcome::Success(_) = outcome {
                                Err(ProjectionError::new(Some(s), event))
                            } else {
                                // Ignore for idempotence reasons
                                Ok(s)
                            }
                        } else {
                            Ok(FlowState {
                                outcome: Some(FlowOutcome::Aborted),
                                timing: FlowTimingRecords {
                                    last_attempt_finished_at: Some(event_time),
                                    ..s.timing
                                },
                                start_condition: None,
                                ..s
                            })
                        }
                    }
                }
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ProjectionEvent<FlowID> for FlowEvent {
    fn matches_query(&self, query: &FlowID) -> bool {
        self.flow_id() == *query
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
