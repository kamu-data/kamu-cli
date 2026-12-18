// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use event_sourcing as evs;
use kamu_flow_system as fs;
use kamu_task_system as ts;

use super::{FlowActivationCause, FlowDownstreamLink, FlowStartCondition};
use crate::prelude::*;
use crate::queries::Task;
use crate::utils;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Event in the history of a flow
#[derive(Interface)]
#[graphql(
    field(
        name = "event_id",
        ty = "&EventID",
        desc = "Unique identifier of the event"
    ),
    field(
        name = "event_time",
        ty = "&DateTime<Utc>",
        desc = "Time the event occurred"
    )
)]
pub enum FlowEvent {
    /// Flow initiated
    Initiated(FlowEventInitiated),
    /// Start condition defined
    StartConditionUpdated(FlowEventStartConditionUpdated),
    /// Config snapshot modified
    ConfigSnapshotModified(FlowConfigSnapshotModified),
    /// Retry policy modified
    RetryPolicyModified(FlowEventRetryPolicyModified),
    /// Flow scheduled for activation
    ScheduledForActivation(FlowEventScheduledForActivation),
    /// Secondary activation cause added
    ActivationCauseAdded(FlowEventActivationCauseAdded),
    /// Associated task has changed status
    TaskChanged(FlowEventTaskChanged),
    /// Completed flow
    Completed(FlowEventCompleted),
    /// Aborted flow (user cancellation or system factor, such as ds delete)
    Aborted(FlowEventAborted),
}

impl FlowEvent {
    pub async fn build(
        event_id: evs::EventID,
        event: fs::FlowEvent,
        flow_state: &fs::FlowState,
        task_records: &HashMap<ts::TaskID, fs::FlowTaskRecord>,
        ctx: &Context<'_>,
    ) -> Result<Self> {
        Ok(match event {
            fs::FlowEvent::Initiated(e) => {
                Self::Initiated(FlowEventInitiated::build(event_id, e, ctx).await?)
            }
            fs::FlowEvent::StartConditionUpdated(e) => {
                let start_condition =
                    FlowStartCondition::create_from_raw_flow_data(flow_state, &e.start_condition);
                Self::StartConditionUpdated(FlowEventStartConditionUpdated::new(
                    event_id,
                    e.event_time,
                    start_condition,
                ))
            }
            fs::FlowEvent::ConfigSnapshotModified(e) => {
                Self::ConfigSnapshotModified(FlowConfigSnapshotModified::build(event_id, e))
            }
            fs::FlowEvent::RetryPolicyModified(e) => {
                Self::RetryPolicyModified(FlowEventRetryPolicyModified::build(event_id, &e))
            }
            fs::FlowEvent::ActivationCauseAdded(e) => Self::ActivationCauseAdded(
                FlowEventActivationCauseAdded::build(event_id, e, ctx).await?,
            ),
            fs::FlowEvent::ScheduledForActivation(e) => {
                Self::ScheduledForActivation(FlowEventScheduledForActivation::new(
                    event_id,
                    e.event_time,
                    e.scheduled_for_activation_at,
                ))
            }
            fs::FlowEvent::TaskScheduled(e) => Self::TaskChanged(FlowEventTaskChanged::new(
                event_id,
                e.event_time,
                e.task_id,
                TaskStatus::Queued,
                None,
                task_records.get(&e.task_id).cloned(),
            )),
            fs::FlowEvent::TaskRunning(e) => Self::TaskChanged(FlowEventTaskChanged::new(
                event_id,
                e.event_time,
                e.task_id,
                TaskStatus::Running,
                None,
                task_records.get(&e.task_id).cloned(),
            )),
            fs::FlowEvent::TaskFinished(e) => Self::TaskChanged(FlowEventTaskChanged::new(
                event_id,
                e.event_time,
                e.task_id,
                TaskStatus::Finished,
                e.next_attempt_at,
                task_records.get(&e.task_id).cloned(),
            )),
            fs::FlowEvent::Completed(e) => Self::Completed(FlowEventCompleted::new(event_id, &e)),
            fs::FlowEvent::Aborted(e) => Self::Aborted(FlowEventAborted::new(event_id, &e)),
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Flow was created
#[derive(SimpleObject)]
pub struct FlowEventInitiated {
    /// Unique identifier of the event
    event_id: EventID,
    /// Time the event occurred
    event_time: DateTime<Utc>,
    /// Reason the flow was started
    activation_cause: FlowActivationCause,
}

impl FlowEventInitiated {
    pub(crate) async fn build(
        event_id: evs::EventID,
        event: fs::FlowEventInitiated,
        ctx: &Context<'_>,
    ) -> Result<Self> {
        Ok(Self {
            event_id: event_id.into(),
            event_time: event.event_time,
            activation_cause: FlowActivationCause::build(&event.activation_cause, ctx).await?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Flow's start condition was set
#[derive(SimpleObject)]
pub struct FlowEventStartConditionUpdated {
    /// Unique identifier of the event
    event_id: EventID,
    /// Time the event occurred
    event_time: DateTime<Utc>,
    /// What the flow waits for before it runs
    start_condition: FlowStartCondition,
}

impl FlowEventStartConditionUpdated {
    fn new(
        event_id: evs::EventID,
        event_time: DateTime<Utc>,
        start_condition: FlowStartCondition,
    ) -> Self {
        Self {
            event_id: event_id.into(),
            event_time,
            start_condition,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Another reason to run was added to a waiting flow
#[derive(SimpleObject)]
pub struct FlowEventActivationCauseAdded {
    /// Unique identifier of the event
    event_id: EventID,
    /// Time the event occurred
    event_time: DateTime<Utc>,
    /// Added reason to run the flow
    activation_cause: FlowActivationCause,
}

impl FlowEventActivationCauseAdded {
    pub(crate) async fn build(
        event_id: evs::EventID,
        event: fs::FlowEventActivationCauseAdded,
        ctx: &Context<'_>,
    ) -> Result<Self> {
        Ok(Self {
            event_id: event_id.into(),
            event_time: event.event_time,
            activation_cause: FlowActivationCause::build(&event.activation_cause, ctx).await?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Configuration used by the flow was changed
#[derive(SimpleObject)]
pub struct FlowConfigSnapshotModified {
    /// Unique identifier of the event
    event_id: EventID,
    /// Time the event occurred
    event_time: DateTime<Utc>,
    /// New configuration of the flow
    config_snapshot: FlowConfigRule,
}

impl FlowConfigSnapshotModified {
    pub(crate) fn build(event_id: evs::EventID, event: fs::FlowConfigSnapshotModified) -> Self {
        Self {
            event_id: event_id.into(),
            event_time: event.event_time,
            config_snapshot: event.config_snapshot.into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Retry policy used by the flow was changed
#[derive(SimpleObject)]
pub struct FlowEventRetryPolicyModified {
    /// Unique identifier of the event
    event_id: EventID,
    /// Time the event occurred
    event_time: DateTime<Utc>,
    /// New retry policy, null if failed runs are not retried
    retry_policy: Option<FlowRetryPolicy>,
}

impl FlowEventRetryPolicyModified {
    pub(crate) fn build(event_id: evs::EventID, event: &fs::FlowEventRetryPolicyModified) -> Self {
        Self {
            event_id: event_id.into(),
            event_time: event.event_time,
            retry_policy: event.retry_policy.map(Into::into),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Flow's planned activation time was set
#[derive(SimpleObject)]
#[graphql(complex)]
pub struct FlowEventScheduledForActivation {
    /// Unique identifier of the event
    event_id: EventID,
    /// Time the event occurred
    event_time: DateTime<Utc>,
    /// Time the flow is planned to activate
    scheduled_for_activation_at: DateTime<Utc>,
}

#[ComplexObject]
impl FlowEventScheduledForActivation {
    #[graphql(skip)]
    fn new(
        event_id: evs::EventID,
        event_time: DateTime<Utc>,
        scheduled_for_activation_at: DateTime<Utc>,
    ) -> Self {
        Self {
            event_id: event_id.into(),
            event_time,
            scheduled_for_activation_at,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Task of the flow was scheduled, started or finished
#[derive(SimpleObject)]
#[graphql(complex)]
pub struct FlowEventTaskChanged {
    /// Unique identifier of the event
    event_id: EventID,
    /// Time the event occurred
    event_time: DateTime<Utc>,
    /// Identifier of the task
    task_id: TaskID,
    /// New status of the task
    task_status: TaskStatus,
    /// Time of the next attempt after a retryable failure, null otherwise
    next_attempt_at: Option<DateTime<Utc>>,
    /// `None` for a task of the legacy task system
    #[graphql(skip)]
    task_record: Option<fs::FlowTaskRecord>,
}

#[ComplexObject]
impl FlowEventTaskChanged {
    #[graphql(skip)]
    fn new(
        event_id: evs::EventID,
        event_time: DateTime<Utc>,
        task_id: ts::TaskID,
        task_status: TaskStatus,
        next_attempt_at: Option<DateTime<Utc>>,
        task_record: Option<fs::FlowTaskRecord>,
    ) -> Self {
        Self {
            event_id: event_id.into(),
            event_time,
            task_id: task_id.into(),
            task_status,
            next_attempt_at,
            task_record,
        }
    }

    /// Task of the flow
    async fn task(&self, ctx: &Context<'_>) -> Result<Task> {
        if let Some(task_record) = &self.task_record {
            return Ok(task_record.clone().into());
        }

        let task_state = utils::get_task(ctx, self.task_id.into()).await?;
        Ok(task_state.into())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Flow completed with an outcome
#[derive(SimpleObject)]
#[graphql(complex)]
pub struct FlowEventCompleted {
    /// Unique identifier of the event
    event_id: EventID,
    /// Time the event occurred
    event_time: DateTime<Utc>,
    #[graphql(skip)]
    flow_id: fs::FlowID,
}

#[ComplexObject]
impl FlowEventCompleted {
    #[graphql(skip)]
    fn new(event_id: evs::EventID, event: &fs::FlowEventCompleted) -> Self {
        Self {
            event_id: event_id.into(),
            event_time: event.event_time,
            flow_id: event.flow_id,
        }
    }

    /// Flows activated by this flow's completion. Filled asynchronously, so
    /// the list may lag briefly behind the completion
    async fn downstream_flows(&self, ctx: &Context<'_>) -> Result<Vec<FlowDownstreamLink>> {
        FlowDownstreamLink::build_list(ctx, self.flow_id).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Flow was aborted
#[derive(SimpleObject)]
pub struct FlowEventAborted {
    /// Unique identifier of the event
    event_id: EventID,
    /// Time the event occurred
    event_time: DateTime<Utc>,
}

impl FlowEventAborted {
    fn new(event_id: evs::EventID, event: &fs::FlowEventAborted) -> Self {
        Self {
            event_id: event_id.into(),
            event_time: event.event_time,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
