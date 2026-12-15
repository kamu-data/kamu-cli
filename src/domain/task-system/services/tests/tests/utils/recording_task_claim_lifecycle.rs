// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use internal_error::{InternalError, ResultIntoInternal};
use kamu_task_system::*;
use tokio::sync::watch;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Changes the queue the way the task integration does, and records each
/// call: an error completes the entry, a panic or an abandoned claim requeues
/// it counting an attempt, a shutdown requeues it without counting
#[dill::component(pub)]
#[dill::interface(dyn TaskClaimLifecycle)]
pub struct RecordingTaskClaimLifecycle {
    queue: Arc<dyn TaskQueueRepository>,
    recorder: Arc<LifecycleRecorder>,
}

#[async_trait::async_trait]
impl TaskClaimLifecycle for RecordingTaskClaimLifecycle {
    async fn on_claim(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<TaskClaimDecision, TaskClaimLifecycleError> {
        let task_id = entry.entry().task_id;
        self.recorder.wait_while_claims_paused().await;
        match self.recorder.take_claim_failure() {
            Some(ClaimFailure::Error) => {
                return Err(InternalError::new("scripted claim error").into());
            }
            Some(ClaimFailure::Interrupted) => return Err(TaskClaimLifecycleError::Interrupted),
            Some(ClaimFailure::Panic) => panic!("scripted claim panic"),
            None => {}
        }
        if self.recorder.refuses(task_id) {
            self.recorder.record(LifecycleCall::Refused(task_id));
            return Ok(TaskClaimDecision::Refuse);
        }
        self.recorder.record(LifecycleCall::Claimed(task_id));
        Ok(TaskClaimDecision::Accept)
    }

    async fn on_error(
        &self,
        entry: &ClaimedTaskQueueEntry,
        _error: &InternalError,
    ) -> Result<(), TaskClaimLifecycleError> {
        match self.recorder.take_hook_failure() {
            Some(HookFailure::Error) => {
                return Err(InternalError::new("scripted hook error").into());
            }
            Some(HookFailure::Interrupted) => return Err(TaskClaimLifecycleError::Interrupted),
            None => {}
        }
        self.recorder
            .record(LifecycleCall::Errored(entry.entry().task_id));
        self.queue
            .complete(&entry.claim().claim_token)
            .await
            .int_err()?;
        Ok(())
    }

    async fn on_panic(
        &self,
        entry: &ClaimedTaskQueueEntry,
        panic_message: &str,
    ) -> Result<(), TaskClaimLifecycleError> {
        self.recorder.record(LifecycleCall::Panicked(
            entry.entry().task_id,
            panic_message.to_string(),
        ));
        self.requeue(entry, true).await
    }

    async fn on_shutdown(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<(), TaskClaimLifecycleError> {
        self.recorder
            .record(LifecycleCall::ShutDown(entry.entry().task_id));
        self.requeue(entry, false).await
    }

    async fn on_abandoned(
        &self,
        entry: &ClaimedTaskQueueEntry,
    ) -> Result<(), TaskClaimLifecycleError> {
        self.recorder
            .record(LifecycleCall::Abandoned(entry.entry().task_id));
        self.requeue(entry, true).await
    }
}

impl RecordingTaskClaimLifecycle {
    async fn requeue(
        &self,
        entry: &ClaimedTaskQueueEntry,
        count_attempt: bool,
    ) -> Result<(), TaskClaimLifecycleError> {
        self.queue
            .requeue(&entry.claim().claim_token, count_attempt)
            .await
            .int_err()?;
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LifecycleCall {
    Claimed(odf::ResourceID),
    Refused(odf::ResourceID),
    Errored(odf::ResourceID),
    Panicked(odf::ResourceID, String),
    ShutDown(odf::ResourceID),
    Abandoned(odf::ResourceID),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimFailure {
    Error,
    Panic,
    Interrupted,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookFailure {
    Error,
    Interrupted,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct LifecycleRecorder {
    calls: Mutex<Vec<LifecycleCall>>,
    refusals: Mutex<HashSet<odf::ResourceID>>,
    claim_failure: Mutex<Option<ClaimFailure>>,
    hook_failure: Mutex<Option<HookFailure>>,
    claims_paused: watch::Sender<bool>,
    paused_claims: AtomicUsize,
}

impl Default for LifecycleRecorder {
    fn default() -> Self {
        Self {
            calls: Mutex::default(),
            refusals: Mutex::default(),
            claim_failure: Mutex::default(),
            hook_failure: Mutex::default(),
            claims_paused: watch::Sender::new(false),
            paused_claims: AtomicUsize::new(0),
        }
    }
}

impl LifecycleRecorder {
    /// Claims wait in `on_claim` until [`Self::resume_claims`]
    pub fn pause_claims(&self) {
        self.claims_paused.send_replace(true);
    }

    pub fn resume_claims(&self) {
        self.claims_paused.send_replace(false);
    }

    /// Claims that reached `on_claim` while paused
    pub fn paused_claims(&self) -> usize {
        self.paused_claims.load(Ordering::SeqCst)
    }

    async fn wait_while_claims_paused(&self) {
        let mut paused = self.claims_paused.subscribe();
        if *paused.borrow_and_update() {
            self.paused_claims.fetch_add(1, Ordering::SeqCst);
            paused.wait_for(|paused| !*paused).await.unwrap();
        }
    }

    pub fn calls(&self) -> Vec<LifecycleCall> {
        self.calls.lock().unwrap().clone()
    }

    /// Claims of the task are refused until [`Self::accept`]
    pub fn refuse(&self, task_id: odf::ResourceID) {
        self.refusals.lock().unwrap().insert(task_id);
    }

    pub fn accept(&self, task_id: odf::ResourceID) {
        self.refusals.lock().unwrap().remove(&task_id);
    }

    /// The next claim of any task fails this way, once
    pub fn fail_next_claim(&self, failure: ClaimFailure) {
        *self.claim_failure.lock().unwrap() = Some(failure);
    }

    /// The next `on_error` fails, once
    pub fn fail_next_hook(&self, failure: HookFailure) {
        *self.hook_failure.lock().unwrap() = Some(failure);
    }

    fn take_hook_failure(&self) -> Option<HookFailure> {
        self.hook_failure.lock().unwrap().take()
    }

    fn record(&self, call: LifecycleCall) {
        self.calls.lock().unwrap().push(call);
    }

    fn refuses(&self, task_id: odf::ResourceID) -> bool {
        self.refusals.lock().unwrap().contains(&task_id)
    }

    fn take_claim_failure(&self) -> Option<ClaimFailure> {
        self.claim_failure.lock().unwrap().take()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
