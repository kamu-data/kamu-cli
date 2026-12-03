// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use database_common::transaction;
use internal_error::{InternalError, ResultIntoInternal};
use time_source::SystemTimeSource;
use wakeup_listener::{WakeHint, WakeupListener, WakeupListenerConfig};

use crate::controller_runtime::{
    ResourceControllerDrainGate,
    ResourceControllerDrainHoldBack,
    ResourceControllerPassPlanner,
    ResourceControllerRegistration,
    ResourceControllerRuntimeMetrics,
    ResourceProcessAttempt,
    ResourceProcessExecutor,
};
use crate::domain::{
    ResourceControllerRuntimeConfig,
    ResourceControllerStateRepository,
    ResourceID,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Drives one registered controller.
///
/// A drain repeats passes until a pass finds nothing to do:
///
/// ```text
/// plan a pass (eligible + extra resources, minus suppressed ones)
///   -> process the candidates, a few at a time
///   -> record each outcome in the bookkeeping
///   -> plan again
/// ```
///
/// Why the drain ends: every outcome makes its resource drop out of the next
/// pass, unless its next step is due at once:
/// - `Done` suppresses an eligible resource until it changes. An extra one ignores `Done`, so the
///   drain holds it back instead.
/// - `RetryAt` in the future and a failure both set `not_before`, which suppresses either kind
///   until then.
/// - `RetryAt` already passed is the controller saying "the next step is due now": the resource is
///   processed again in the next pass, which is how a multi-step reconciliation runs its steps back
///   to back. A controller that never stops doing so is held back after a few calls
///   (`ResourceControllerDrainHoldBack`).
pub(crate) struct ResourceControllerLoop {
    registration: ResourceControllerRegistration,
    catalog: dill::Catalog,
    config: Arc<ResourceControllerRuntimeConfig>,
    wakeup_config: Arc<WakeupListenerConfig>,
    time_source: Arc<dyn SystemTimeSource>,
    metrics: Arc<ResourceControllerRuntimeMetrics>,
    /// Shared by every loop of this controller
    drain_gate: Arc<ResourceControllerDrainGate>,
}

impl ResourceControllerLoop {
    pub fn new(
        registration: ResourceControllerRegistration,
        catalog: dill::Catalog,
        config: Arc<ResourceControllerRuntimeConfig>,
        wakeup_config: Arc<WakeupListenerConfig>,
        time_source: Arc<dyn SystemTimeSource>,
        metrics: Arc<ResourceControllerRuntimeMetrics>,
        drain_gate: Arc<ResourceControllerDrainGate>,
    ) -> Self {
        Self {
            registration,
            catalog,
            config,
            wakeup_config,
            time_source,
            metrics,
            drain_gate,
        }
    }

    pub fn registration(&self) -> &ResourceControllerRegistration {
        &self.registration
    }

    /// `process` calls every loop of this controller made so far
    pub fn processed_by_all_drains(&self) -> usize {
        self.drain_gate.processed()
    }

    /// Processes pass after pass until no resource needs attention now. The
    /// listener, when the agent's loop drains, gets a heartbeat per pass, so a
    /// long drain still proves the loop alive.
    ///
    /// The hold-back is the caller's, so that several drains can share one.
    pub async fn drain(
        &self,
        listener: Option<&dyn WakeupListener>,
        hold_back: &mut ResourceControllerDrainHoldBack,
    ) -> Result<ResourceControllerDrainReport, InternalError> {
        let _turn = self.drain_gate.enter().await;

        let planner = ResourceControllerPassPlanner::new(
            &self.registration,
            &self.catalog,
            self.config.batch_size.get(),
        );
        let executor =
            ResourceProcessExecutor::new(&self.registration, self.config.process_concurrency.get());

        let mut processed = 0;

        loop {
            let planned_at = self.time_source.now();
            let pass = planner.plan(planned_at, hold_back).await?;

            // Only the last, empty pass tells what is left waiting: an earlier
            // pass may have deferred a resource that a later one processed
            if pass.is_empty() {
                self.update_failing_resources().await?;
                return Ok(ResourceControllerDrainReport {
                    processed,
                    extras_listed_at: planned_at,
                    earliest_deferred_extra: pass.earliest_deferred_extra(),
                    held_back: pass.held_back(),
                });
            }

            let attempts = executor.run(pass.into_candidates()).await;

            // Every call of the batch ran, so each is counted before recording,
            // which may fail the drain halfway
            for (candidate, attempt) in &attempts {
                processed += 1;
                self.drain_gate.count_processed();
                self.metrics
                    .on_processed(&self.registration.meta().controller_name, attempt.kind());
                hold_back.note_attempt(
                    candidate,
                    attempt,
                    self.registration.meta().controller_name.as_str(),
                );
            }

            for (candidate, attempt) in &attempts {
                // A failure to record fails the drain: the loop is then
                // restarted, and the resource processed again
                transaction!(
                    |repository: Arc<dyn ResourceControllerStateRepository>| -> Result<_, InternalError> {
                        self.record_outcome(repository.as_ref(), candidate.id(), attempt)
                            .await
                    }
                )?;
            }

            if let Some(listener) = listener {
                listener.heartbeat();
            }
        }
    }

    /// Sets the gauge of failing resources from the bookkeeping storage
    async fn update_failing_resources(&self) -> Result<(), InternalError> {
        let controller_name = &self.registration.meta().controller_name;
        let count = transaction!(
            |repository: Arc<dyn ResourceControllerStateRepository>| -> Result<_, InternalError> {
                repository.count_failing_resources(controller_name).await
            }
        )?;

        self.metrics.set_failing_resources(controller_name, count);
        Ok(())
    }

    /// Saves the bookkeeping of a resource after an attempt to process it
    async fn record_outcome(
        &self,
        repository: &dyn ResourceControllerStateRepository,
        id: ResourceID,
        attempt: &ResourceProcessAttempt,
    ) -> Result<(), InternalError> {
        let meta = self.registration.meta();
        // The previous row carries the failure count and what the controller
        // handled before, which a retry or failure keeps
        let previous = repository.get_state(&meta.controller_name, &id).await?;
        let state = attempt.next_state(
            meta,
            id,
            previous.as_ref(),
            self.time_source.now(),
            &self.config.failure_backoff,
        );
        repository.upsert_state(&state).await
    }

    /// Waits until the next drain is due.
    ///
    /// The wait ends at whichever comes first:
    ///
    /// | Wakeup | Source |
    /// | --- | --- |
    /// | A hint for the controller's schema | the lifecycle message consumer, through `ResourceControllerHints` |
    /// | The effective deadline | the earliest moment a resource becomes due and is no longer suppressed |
    /// | The fallback timeout | `maxListeningTimeout`: a safety net for a missed hint |
    ///
    /// The effective deadline is the earliest of these moments, because no
    /// single store knows them all:
    ///
    /// - the earliest `not_before` of a resource the eligibility predicates select, from the
    ///   bookkeeping storage (a retry, or the end of a backoff);
    /// - the controller's `next_extra_deadline` after the last listing of extra resources. One due
    ///   by then belongs to extra resources the drain saw: processed, or left out for their
    ///   backoff. One due after it, even if already passed by the time the wait starts, was not
    ///   considered and makes the loop drain again at once;
    /// - the earliest `not_before` among extra resources the last pass left out. This is what keeps
    ///   an extra resource that keeps failing, and whose own due time passed long ago, from waking
    ///   the loop again and again during its backoff.
    ///
    /// After a drain that held resources back, the loop pauses instead for the
    /// minimum delay of the failure backoff, which no hint ends.
    ///
    /// The deadline is re-read after every drain, so it needs no timers: a
    /// resource scheduled earlier than the awaited moment comes with a hint, and
    /// one postponed is found not due when the loop wakes.
    pub async fn wait(
        &self,
        listener: &dyn WakeupListener,
        drained: &ResourceControllerDrainReport,
    ) -> Result<(), InternalError> {
        // The drain held back resources whose controller never settles, which
        // are due again at once by definition. Pausing keeps them from
        // spinning the loop, and no hint ends the pause: such a controller
        // writes status on every call, which hints its own loop. A hint that
        // arrives meanwhile is kept for the next wait.
        if drained.held_back() {
            let pause =
                chrono::Duration::from_std(self.config.failure_backoff.min_delay).int_err()?;
            self.time_source.sleep(pause).await;
            tracing::debug!(
                ?pause,
                "Resource controller paused for the resources it held back"
            );
            return Ok(());
        }

        let deadline = self.effective_deadline(drained).await?;
        // Read after the queries, so that their time is not slept again
        let now = self.time_source.now();

        let wait_for_hint = listener.wait_wake(
            self.wakeup_config.max_listening_timeout,
            self.wakeup_config.min_debounce_interval,
        );

        let Some(deadline) = deadline else {
            let hint = wait_for_hint.await?;
            tracing::debug!(?hint, "Resource controller woke up");
            return Ok(());
        };

        // Passed: a resource became due after the last pass looked, so the
        // loop drains again at once
        let Ok(sleep_for) = (deadline - now).to_std() else {
            return Ok(());
        };
        if sleep_for.is_zero() {
            return Ok(());
        }
        let sleep_for = chrono::Duration::from_std(sleep_for).int_err()?;

        tokio::select! {
            hint = wait_for_hint => {
                tracing::debug!(hint = ?hint?, "Resource controller woke up");
            }
            () = self.time_source.sleep(sleep_for) => {
                tracing::debug!(hint = ?WakeHint::Timeout, %deadline, "Resource controller woke up at its deadline");
            }
        }

        Ok(())
    }

    /// The earliest moment a resource becomes due and is no longer suppressed
    async fn effective_deadline(
        &self,
        drained: &ResourceControllerDrainReport,
    ) -> Result<Option<DateTime<Utc>>, InternalError> {
        let query = self.registration.actionable_query();
        let stored = transaction!(
            |repository: Arc<dyn ResourceControllerStateRepository>| -> Result<_, InternalError> {
                repository.find_next_deadline(query).await
            }
        )?;

        let extra = self
            .registration
            .controller()
            .next_extra_deadline(drained.extras_listed_at())
            .await?;

        Ok([stored, extra, drained.earliest_deferred_extra()]
            .into_iter()
            .flatten()
            .min())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a drain did, and what it left waiting
#[derive(Debug)]
pub(crate) struct ResourceControllerDrainReport {
    processed: usize,
    extras_listed_at: DateTime<Utc>,
    earliest_deferred_extra: Option<DateTime<Utc>>,
    held_back: bool,
}

impl ResourceControllerDrainReport {
    /// `process` calls made
    pub fn processed(&self) -> usize {
        self.processed
    }

    /// The moment the last pass listed the extra resources. Those due by then
    /// were processed or deferred; those due later were not considered yet.
    pub fn extras_listed_at(&self) -> DateTime<Utc> {
        self.extras_listed_at
    }

    /// The earliest moment an extra resource left out for its backoff becomes
    /// due. The bookkeeping storage cannot compute it, since it does not know
    /// the extra set.
    pub fn earliest_deferred_extra(&self) -> Option<DateTime<Utc>> {
        self.earliest_deferred_extra
    }

    /// Whether the drain held back resources that are still due
    pub fn held_back(&self) -> bool {
        self.held_back
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
