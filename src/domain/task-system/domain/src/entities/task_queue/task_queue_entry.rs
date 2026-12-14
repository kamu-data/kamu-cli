// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};

use crate::{ConcurrencyKey, TaskClaim, TaskKind, TaskPriority};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A task's place in the queue, and its claim while a worker runs it. Lives
/// from admission until the task completes or is cancelled
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskQueueEntry {
    pub task_id: odf::ResourceID,
    pub task_kind: TaskKind,
    pub concurrency_key: Option<ConcurrencyKey>,
    pub priority: TaskPriority,
    /// Enqueue order; kept when the entry is requeued
    pub sequence: i64,
    pub enqueued_at: DateTime<Utc>,
    /// Requeues after a crash or an abandoned claim; a graceful shutdown does
    /// not count
    pub reschedule_attempts: u32,
    pub claim: Option<TaskClaim>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
