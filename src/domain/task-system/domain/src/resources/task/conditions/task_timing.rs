// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use odf::metadata::resources::{ResourceConditionType, ResourceExtensionType};
use serde::{Deserialize, Serialize};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const TASK_CONDITION_TIMING_SCHEMA_URI: &str =
    "https://kamu.dev/schemas/tasks/v1alpha1/TaskTiming";
pub const TASK_CONDITION_TIMING_SCHEMA_DOC: &str =
    include_str!("../../../../../schemas/tasks/v1alpha1/TaskTiming.json");

/// When a task passed the steps of its lifecycle. Whoever writes a `TaskStatus`
/// transition sets the matching time in the same patch; a time once set never
/// changes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TaskTiming {
    /// First admission into the queue
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<DateTime<Utc>>,
    /// First claim by a worker
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<DateTime<Utc>>,
    /// Deletion requested before the task finished
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancellation_requested_at: Option<DateTime<Utc>>,
}

impl TaskTiming {
    /// The fields `next` changed or dropped among those `self` has set
    pub(crate) fn rewritten_fields(&self, next: &Self) -> Vec<&'static str> {
        [
            ("queuedAt", self.queued_at, next.queued_at),
            ("startedAt", self.started_at, next.started_at),
            ("finishedAt", self.finished_at, next.finished_at),
            (
                "cancellationRequestedAt",
                self.cancellation_requested_at,
                next.cancellation_requested_at,
            ),
        ]
        .into_iter()
        .filter(|(_, old, new)| old.is_some() && old != new)
        .map(|(field, _, _)| field)
        .collect()
    }
}

impl ResourceExtensionType for TaskTiming {
    fn type_uri_str() -> &'static str {
        TASK_CONDITION_TIMING_SCHEMA_URI
    }

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        serde_json::to_value(self)
    }

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value)
    }
}

impl ResourceConditionType for TaskTiming {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
