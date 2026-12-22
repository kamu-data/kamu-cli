// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use database_common::TransactionRef;
use futures::future::BoxFuture;
use internal_error::InternalError;
use kamu_task_system::*;
use kamu_task_system_inmem::{InMemoryTaskQueueRepository, InMemoryTaskQueueState};
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;
use tokio::sync::watch;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The in-memory queue, which records the changes of its claims and fails or
/// pauses as its [`TaskQueueScript`] says
pub struct ScriptedTaskQueueRepository {
    inner: InMemoryTaskQueueRepository,
    script: Arc<TaskQueueScript>,
}

#[dill::component(pub)]
#[dill::interface(dyn TaskQueueRepository)]
impl ScriptedTaskQueueRepository {
    pub fn new(
        state: Arc<InMemoryTaskQueueState>,
        wakeup_hub: Arc<InMemoryWakeupHub>,
        transaction_ref: Option<TransactionRef>,
        script: Arc<TaskQueueScript>,
    ) -> Self {
        Self {
            inner: InMemoryTaskQueueRepository::new(state, wakeup_hub, transaction_ref),
            script,
        }
    }
}

#[async_trait::async_trait]
impl TaskQueueRepository for ScriptedTaskQueueRepository {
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
        let Some(entry) = claimed else {
            return Ok(None);
        };

        self.script.wait_while_claims_paused().await;
        if self.script.lose_next_claim.swap(false, Ordering::SeqCst) {
            return Err(ClaimLostRaceError {
                task_id: entry.task_id,
                sequence: entry.sequence,
            }
            .into());
        }
        assert!(
            !self.script.panic_next_claim.swap(false, Ordering::SeqCst),
            "scripted claim panic"
        );
        self.script.record_claim(&entry);
        Ok(Some(entry))
    }

    async fn verify_claim(&self, claim_token: &ClaimToken) -> Result<bool, VerifyClaimError> {
        if self
            .script
            .fail_next_claim_verification
            .swap(false, Ordering::SeqCst)
        {
            return Err(VerifyClaimError::ConcurrentWrite);
        }
        self.inner.verify_claim(claim_token).await
    }

    async fn requeue(
        &self,
        claim_token: &ClaimToken,
        count_attempt: bool,
    ) -> Result<TaskQueueEntry, RequeueTaskError> {
        let entry = self.inner.requeue(claim_token, count_attempt).await?;
        self.script.record(if count_attempt {
            ClaimChange::RequeuedAfterCrash(entry.task_id)
        } else {
            ClaimChange::Released(entry.task_id)
        });
        Ok(entry)
    }

    async fn list_claimed(
        &self,
        task_kind: &TaskKind,
    ) -> Result<Vec<TaskQueueEntry>, InternalError> {
        self.inner.list_claimed(task_kind).await
    }

    async fn complete(&self, claim_token: &ClaimToken) -> Result<(), CompleteTaskError> {
        if self
            .script
            .fail_next_completion
            .swap(false, Ordering::SeqCst)
        {
            return Err(InternalError::new("scripted completion error").into());
        }
        let maybe_interruption = self.script.interruption.lock().unwrap().take();
        if let Some(interruption) = maybe_interruption {
            interruption.await;
        }
        self.inner.complete(claim_token).await?;
        self.script.record_completion(claim_token);
        Ok(())
    }

    async fn remove(&self, task_id: &odf::ResourceID) -> Result<(), RemoveTaskError> {
        self.inner.remove(task_id).await
    }

    async fn stats(&self) -> Result<Vec<TaskKindQueueStats>, InternalError> {
        self.inner.stats().await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A change made to a claim, whether or not its transaction was committed
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimChange {
    Claimed(odf::ResourceID),
    Completed(odf::ResourceID),
    /// Counts a reschedule attempt
    RequeuedAfterCrash(odf::ResourceID),
    Released(odf::ResourceID),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TaskQueueScript {
    changes: Mutex<Vec<ClaimChange>>,
    claims: Mutex<HashMap<ClaimToken, odf::ResourceID>>,
    lose_next_claim: AtomicBool,
    panic_next_claim: AtomicBool,
    fail_next_claim_verification: AtomicBool,
    fail_next_completion: AtomicBool,
    interruption: Mutex<Option<BoxFuture<'static, ()>>>,
    claims_paused: watch::Sender<bool>,
    paused_claims: AtomicUsize,
}

impl Default for TaskQueueScript {
    fn default() -> Self {
        Self {
            changes: Mutex::default(),
            claims: Mutex::default(),
            lose_next_claim: AtomicBool::default(),
            panic_next_claim: AtomicBool::default(),
            fail_next_claim_verification: AtomicBool::default(),
            fail_next_completion: AtomicBool::default(),
            interruption: Mutex::default(),
            claims_paused: watch::Sender::new(false),
            paused_claims: AtomicUsize::default(),
        }
    }
}

impl TaskQueueScript {
    /// The next claim that finds a candidate loses it to another worker, once
    pub fn lose_next_claim(&self) {
        self.lose_next_claim.store(true, Ordering::SeqCst);
    }

    /// The next claim that finds a candidate panics, once
    pub fn panic_next_claim(&self) {
        self.panic_next_claim.store(true, Ordering::SeqCst);
    }

    /// The next check that a claim is still held meets a concurrent write,
    /// once
    pub fn fail_next_claim_verification(&self) {
        self.fail_next_claim_verification
            .store(true, Ordering::SeqCst);
    }

    /// The next completion of a claim fails, once
    pub fn fail_next_completion(&self) {
        self.fail_next_completion.store(true, Ordering::SeqCst);
    }

    /// The next completion of a claim first runs the change of another writer,
    /// once. The completing transaction has read its task by then
    pub(crate) fn interrupt_next_completion(
        &self,
        change: impl Future<Output = ()> + Send + 'static,
    ) {
        *self.interruption.lock().unwrap() = Some(Box::pin(change));
    }

    /// Claims that found a candidate wait until [`Self::resume_claims`]
    pub fn pause_claims(&self) {
        self.claims_paused.send_replace(true);
    }

    pub fn resume_claims(&self) {
        self.claims_paused.send_replace(false);
    }

    /// Claims that had to wait so far
    pub fn paused_claims(&self) -> usize {
        self.paused_claims.load(Ordering::SeqCst)
    }

    pub fn changes(&self) -> Vec<ClaimChange> {
        self.changes.lock().unwrap().clone()
    }

    async fn wait_while_claims_paused(&self) {
        let mut paused = self.claims_paused.subscribe();
        if *paused.borrow_and_update() {
            self.paused_claims.fetch_add(1, Ordering::SeqCst);
            paused.wait_for(|paused| !*paused).await.unwrap();
        }
    }

    fn record(&self, change: ClaimChange) {
        self.changes.lock().unwrap().push(change);
    }

    fn record_claim(&self, entry: &TaskQueueEntry) {
        let claim = entry.claim.as_ref().unwrap();
        self.claims
            .lock()
            .unwrap()
            .insert(claim.claim_token, entry.task_id);
        self.record(ClaimChange::Claimed(entry.task_id));
    }

    fn record_completion(&self, claim_token: &ClaimToken) {
        let task_id = self.claims.lock().unwrap()[claim_token];
        self.record(ClaimChange::Completed(task_id));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
