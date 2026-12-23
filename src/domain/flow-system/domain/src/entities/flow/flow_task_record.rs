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
use kamu_task_system as ts;

use crate::FlowEvent;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the events of a flow say about one of its `Task` resources
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowTaskRecord {
    pub task_id: ts::TaskID,
    pub status: ts::TaskStatus,
    pub outcome: Option<ts::TaskOutcome>,
    pub timing: ts::TaskTimingRecords,
}

impl FlowTaskRecord {
    /// Records, by task ID, of the `Task` resources that the events of one flow
    /// name, given in their order; legacy tasks are left out. A flow does not
    /// follow its task once it is aborted, so a task unfinished by then counts
    /// as cancelled at that moment
    pub fn from_flow_events<'a>(
        events: impl IntoIterator<Item = &'a FlowEvent>,
    ) -> HashMap<ts::TaskID, Self> {
        let mut records = HashMap::<ts::TaskID, Self>::new();

        for event in events {
            match event {
                FlowEvent::TaskScheduled(e) => {
                    if e.task_resource_id.is_some() {
                        records.insert(e.task_id, Self::queued(e.task_id, e.event_time));
                    }
                }
                FlowEvent::TaskRunning(e) => {
                    if let Some(record) = records.get_mut(&e.task_id) {
                        record.status = ts::TaskStatus::Running;
                        record.timing.ran_at = Some(e.event_time);
                    }
                }
                FlowEvent::TaskFinished(e) => {
                    if let Some(record) = records.get_mut(&e.task_id) {
                        record.finish(e.event_time, e.task_outcome.clone());
                    }
                }
                FlowEvent::Aborted(e) => {
                    for record in records.values_mut().filter(|r| r.outcome.is_none()) {
                        record.finish(e.event_time, ts::TaskOutcome::Cancelled);
                    }
                }
                FlowEvent::Initiated(_)
                | FlowEvent::StartConditionUpdated(_)
                | FlowEvent::ConfigSnapshotModified(_)
                | FlowEvent::RetryPolicyModified(_)
                | FlowEvent::ActivationCauseAdded(_)
                | FlowEvent::ScheduledForActivation(_)
                | FlowEvent::Completed(_) => {}
            }
        }

        records
    }

    fn queued(task_id: ts::TaskID, created_at: DateTime<Utc>) -> Self {
        Self {
            task_id,
            status: ts::TaskStatus::Queued,
            outcome: None,
            timing: ts::TaskTimingRecords {
                created_at,
                ran_at: None,
                cancellation_requested_at: None,
                finished_at: None,
            },
        }
    }

    /// The flow does not record when the cancellation of its task was
    /// requested, so a cancelled task gets the time it finished
    fn finish(&mut self, finished_at: DateTime<Utc>, outcome: ts::TaskOutcome) {
        if outcome == ts::TaskOutcome::Cancelled {
            self.timing.cancellation_requested_at = Some(finished_at);
        }
        self.status = ts::TaskStatus::Finished;
        self.outcome = Some(outcome);
        self.timing.finished_at = Some(finished_at);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
