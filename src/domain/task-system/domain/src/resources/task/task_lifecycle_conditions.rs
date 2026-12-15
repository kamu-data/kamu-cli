// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use chrono::{DateTime, Utc};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::{ResourceConditions, ResourceConditionsPatch};
use odf::metadata::resources::ResourceConditionType;
use odf::metadata::tasks::{TaskOutcome, TaskOutcomeCancelled, TaskStatus};

use crate::{TaskExecutionIdentity, TaskTiming};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The conditions that track where a task is in its lifecycle, read from its
/// status, and the patches that move it on. A patch built here passes the
/// task's status rules
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskLifecycleConditions {
    pub status: TaskStatus,
    pub timing: TaskTiming,
    pub outcome: Option<TaskOutcome>,
}

impl TaskLifecycleConditions {
    /// A stored condition that does not decode, or a missing `TaskStatus`, is
    /// an error: the status rules never let one be written
    pub fn read(conditions: &ResourceConditions) -> Result<Self, InternalError> {
        Ok(Self {
            status: Self::decode::<TaskStatus>(conditions)?
                .ok_or_else(|| InternalError::new("Task has no TaskStatus"))?,
            timing: Self::decode::<TaskTiming>(conditions)?.unwrap_or_default(),
            outcome: Self::decode::<TaskOutcome>(conditions)?,
        })
    }

    /// Admitted into the queue under the identity it will run as
    pub fn queued(
        &self,
        identity: TaskExecutionIdentity,
        now: DateTime<Utc>,
    ) -> ResourceConditionsPatch {
        let timing = TaskTiming {
            queued_at: Some(self.timing.queued_at.unwrap_or(now)),
            ..self.timing.clone()
        };
        ResourceConditionsPatch::new()
            .set(TaskStatus::Queued)
            .set(timing)
            .set(identity)
    }

    /// Claimed by a worker. A task run again keeps the time of its first start
    pub fn running(&self, now: DateTime<Utc>) -> ResourceConditionsPatch {
        let timing = TaskTiming {
            started_at: Some(self.timing.started_at.unwrap_or(now)),
            ..self.timing.clone()
        };
        ResourceConditionsPatch::new()
            .set(TaskStatus::Running)
            .set(timing)
    }

    /// Back in the queue after an execution ended without an outcome
    pub fn requeued() -> ResourceConditionsPatch {
        ResourceConditionsPatch::new().set(TaskStatus::Queued)
    }

    /// Finished with the outcome. `cancellation_requested_at` is the deletion
    /// request made before the task finished, whatever its outcome
    pub fn finished(
        &self,
        outcome: TaskOutcome,
        now: DateTime<Utc>,
        cancellation_requested_at: Option<DateTime<Utc>>,
    ) -> ResourceConditionsPatch {
        let timing = TaskTiming {
            finished_at: Some(now),
            cancellation_requested_at,
            ..self.timing.clone()
        };
        ResourceConditionsPatch::new()
            .set(TaskStatus::Finished)
            .set(outcome)
            .set(timing)
    }

    /// Cancelled before it finished, by the deletion requested at
    /// `deletion_requested_at`
    pub fn cancelled(
        &self,
        now: DateTime<Utc>,
        deletion_requested_at: Option<DateTime<Utc>>,
    ) -> ResourceConditionsPatch {
        self.finished(
            TaskOutcome::Cancelled(TaskOutcomeCancelled {}),
            now,
            deletion_requested_at,
        )
    }

    fn decode<C: ResourceConditionType>(
        conditions: &ResourceConditions,
    ) -> Result<Option<C>, InternalError> {
        conditions
            .get::<C>()
            .transpose()
            .int_err()
            .map_err(|err| err.with_context(format!("{} does not decode", C::type_uri_str())))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
