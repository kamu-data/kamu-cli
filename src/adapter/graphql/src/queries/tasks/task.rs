// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use kamu_flow_system as fs;
use kamu_task_system as ts;

use crate::prelude::*;
use crate::queries::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct Task {
    task_id: ts::TaskID,
    status: ts::TaskStatus,
    outcome: Option<ts::TaskOutcome>,
    timing: ts::TaskTimingRecords,
}

/// Unit of work executed on behalf of a flow
#[Object]
impl Task {
    /// Unique and stable identifier of this task
    async fn task_id(&self) -> TaskID {
        self.task_id.into()
    }

    /// Life-cycle status of a task
    async fn status(&self) -> TaskStatus {
        (&self.status).into()
    }

    /// Whether the task was ordered to be cancelled
    async fn cancellation_requested(&self) -> bool {
        self.timing.cancellation_requested_at.is_some()
    }

    /// Describes a certain final outcome of the task once it reaches the
    /// "finished" status
    async fn outcome(&self, ctx: &Context<'_>) -> Result<Option<TaskOutcome>> {
        match self.outcome {
            Some(ref outcome) => Ok(Some(
                TaskOutcome::from_task_outcome(ctx, outcome)
                    .await
                    .int_err()?,
            )),
            None => Ok(None),
        }
    }

    /// Time when task was originally created and placed in a queue
    async fn created_at(&self) -> DateTime<Utc> {
        self.timing.created_at
    }

    /// Time when task transitioned into a running state
    async fn ran_at(&self) -> Option<DateTime<Utc>> {
        self.timing.ran_at
    }

    /// Time when cancellation of task was requested. For a task of a flow that
    /// runs as a `Task` resource, the time it finished as cancelled
    async fn cancellation_requested_at(&self) -> Option<DateTime<Utc>> {
        self.timing.cancellation_requested_at
    }

    /// Time when task has reached a final outcome
    async fn finished_at(&self) -> Option<DateTime<Utc>> {
        self.timing.finished_at
    }
}

impl From<ts::TaskState> for Task {
    fn from(state: ts::TaskState) -> Self {
        Self {
            task_id: state.task_id,
            status: state.status(),
            outcome: state.outcome,
            timing: state.timing,
        }
    }
}

impl From<fs::FlowTaskRecord> for Task {
    fn from(record: fs::FlowTaskRecord) -> Self {
        Self {
            task_id: record.task_id,
            status: record.status,
            outcome: record.outcome,
            timing: record.timing,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
