// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;

use crate::{TaskClaim, TaskQueueEntry};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A queue entry known to hold a claim, as a worker receives it. Its claim
/// token identifies the execution attempt: an attempt stages its output only
/// under destinations derived from it
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedTaskQueueEntry {
    entry: TaskQueueEntry,
}

impl ClaimedTaskQueueEntry {
    pub fn entry(&self) -> &TaskQueueEntry {
        &self.entry
    }

    pub fn claim(&self) -> &TaskClaim {
        let Some(claim) = &self.entry.claim else {
            unreachable!("an entry is checked for its claim when it is wrapped");
        };
        claim
    }
}

impl TryFrom<TaskQueueEntry> for ClaimedTaskQueueEntry {
    type Error = InternalError;

    fn try_from(entry: TaskQueueEntry) -> Result<Self, Self::Error> {
        if entry.claim.is_none() {
            return Err(InternalError::new(format!(
                "Task {} has no claim",
                entry.task_id
            )));
        }
        Ok(Self { entry })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
