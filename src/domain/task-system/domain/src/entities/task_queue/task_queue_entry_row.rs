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
use uuid::Uuid;

use crate::{
    ClaimToken,
    ConcurrencyKey,
    TaskClaim,
    TaskKind,
    TaskPriority,
    TaskQueueEntry,
    WorkerId,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A `task_queue` row, as the Postgres and SQLite repositories read it
#[derive(Debug, Clone)]
pub struct TaskQueueEntryRow {
    pub task_id: Uuid,
    pub task_kind: String,
    pub concurrency_key: Option<String>,
    pub priority: i32,
    pub sequence: i64,
    pub enqueued_at: DateTime<Utc>,
    pub reschedule_attempts: i32,
    pub claim_token: Option<Uuid>,
    pub worker_id: Option<String>,
    pub claimed_at: Option<DateTime<Utc>>,
}

impl TryFrom<TaskQueueEntryRow> for TaskQueueEntry {
    type Error = InternalError;

    fn try_from(row: TaskQueueEntryRow) -> Result<Self, Self::Error> {
        let claim = match (row.claim_token, row.worker_id, row.claimed_at) {
            (Some(claim_token), Some(worker_id), Some(claimed_at)) => Some(TaskClaim {
                claim_token: ClaimToken::new(claim_token),
                worker_id: WorkerId::new(worker_id),
                claimed_at,
            }),
            (None, None, None) => None,
            (claim_token, worker_id, claimed_at) => {
                return Err(InternalError::new(format!(
                    "Task {} has a partial claim: token {claim_token:?}, worker {worker_id:?}, \
                     claimed at {claimed_at:?}",
                    row.task_id
                )));
            }
        };

        Ok(Self {
            task_id: odf::ResourceID::new(row.task_id),
            task_kind: TaskKind::try_new(row.task_kind).int_err()?,
            concurrency_key: row.concurrency_key.map(ConcurrencyKey::new),
            priority: TaskPriority::new(row.priority),
            sequence: row.sequence,
            enqueued_at: row.enqueued_at,
            reschedule_attempts: u32::try_from(row.reschedule_attempts).int_err()?,
            claim,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
