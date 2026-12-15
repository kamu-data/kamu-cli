// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use chrono::{DateTime, Utc};
use database_common::TransactionRef;
use internal_error::InternalError;
use kamu_task_system::*;
use kamu_task_system_inmem::{InMemoryTaskQueueRepository, InMemoryTaskQueueState};
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The in-memory queue, losing a claim race when [`ClaimRaces`] says so:
/// the claim finds its candidate, then reports it claimed by another worker
pub struct RacingTaskQueueRepository {
    inner: InMemoryTaskQueueRepository,
    races: Arc<ClaimRaces>,
}

#[dill::component(pub)]
#[dill::interface(dyn TaskQueueRepository)]
impl RacingTaskQueueRepository {
    pub fn new(
        state: Arc<InMemoryTaskQueueState>,
        wakeup_hub: Arc<InMemoryWakeupHub>,
        transaction_ref: Option<TransactionRef>,
        races: Arc<ClaimRaces>,
    ) -> Self {
        Self {
            inner: InMemoryTaskQueueRepository::new(state, wakeup_hub, transaction_ref),
            races,
        }
    }
}

#[async_trait::async_trait]
impl TaskQueueRepository for RacingTaskQueueRepository {
    async fn enqueue(
        &self,
        entry: NewTaskQueueEntry,
        enqueued_at: DateTime<Utc>,
    ) -> Result<TaskQueueEntry, EnqueueTaskError> {
        self.inner.enqueue(entry, enqueued_at).await
    }

    async fn claim(
        &self,
        task_kind: &TaskKind,
        worker_id: &WorkerId,
        claimed_at: DateTime<Utc>,
        skipped_sequences: &[i64],
    ) -> Result<Option<TaskQueueEntry>, ClaimTaskError> {
        let claimed = self
            .inner
            .claim(task_kind, worker_id, claimed_at, skipped_sequences)
            .await?;
        match claimed {
            Some(entry) if self.races.take_loss() => Err(ClaimLostRaceError {
                task_id: entry.task_id,
                sequence: entry.sequence,
            }
            .into()),
            claimed => Ok(claimed),
        }
    }

    async fn verify_claim(&self, claim_token: &ClaimToken) -> Result<bool, InternalError> {
        self.inner.verify_claim(claim_token).await
    }

    async fn requeue(
        &self,
        claim_token: &ClaimToken,
        count_attempt: bool,
    ) -> Result<TaskQueueEntry, RequeueTaskError> {
        self.inner.requeue(claim_token, count_attempt).await
    }

    async fn list_claimed(
        &self,
        task_kind: &TaskKind,
    ) -> Result<Vec<TaskQueueEntry>, InternalError> {
        self.inner.list_claimed(task_kind).await
    }

    async fn complete(&self, claim_token: &ClaimToken) -> Result<(), CompleteTaskError> {
        self.inner.complete(claim_token).await
    }

    async fn remove(&self, task_id: &odf::ResourceID) -> Result<(), RemoveTaskError> {
        self.inner.remove(task_id).await
    }

    async fn stats(&self) -> Result<Vec<TaskKindQueueStats>, InternalError> {
        self.inner.stats().await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
pub struct ClaimRaces {
    lose_next: AtomicBool,
}

impl ClaimRaces {
    /// The next claim that finds a candidate loses the race, once
    pub fn lose_next(&self) {
        self.lose_next.store(true, Ordering::SeqCst);
    }

    fn take_loss(&self) -> bool {
        self.lose_next.swap(false, Ordering::SeqCst)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
