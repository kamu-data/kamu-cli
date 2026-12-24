// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::time::Duration;

use dill::Catalog;
use kamu_task_system::*;
use wakeup_listener::{WakeHint, WakeupListener};

use crate::{QUIET_PERIOD, SIGNAL_TIMEOUT, SUBSCRIPTION_PERIOD, TaskEventStoreTestSuiteHarness};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The storage commits each step before the listener is checked
pub async fn test_wakes_up_only_when_task_is_queued(catalog: &Catalog) {
    use TaskEventStoreTestSuiteHarness as Harness;

    let listener = QueueListener::subscribe(catalog).await;
    let task_id = Harness::new_task_id_committed(catalog).await;

    Harness::save_committed(catalog, task_id, |h| h.created(task_id, None)).await;
    listener.assert_woken().await;

    // A task starts running: not a reason to wake up
    Harness::save_committed(catalog, task_id, |h| h.running(task_id)).await;
    listener.assert_quiet().await;

    // A requeue (e.g. crash recovery) must wake up the agent
    Harness::save_committed(catalog, task_id, |h| h.requeued(task_id)).await;
    listener.assert_woken().await;

    // A task runs again and finishes: not a reason to wake up
    Harness::save_committed(catalog, task_id, |h| h.running(task_id)).await;
    Harness::save_committed(catalog, task_id, |h| {
        h.finished(task_id, TaskOutcome::Success(TaskResult::empty()))
    })
    .await;
    listener.assert_quiet().await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct QueueListener {
    listener: Box<dyn WakeupListener>,
}

impl QueueListener {
    /// A listener with every signal of its subscription consumed
    async fn subscribe(catalog: &Catalog) -> Self {
        let this = Self {
            listener: catalog
                .get_one::<dyn TaskQueueWakeupSource>()
                .unwrap()
                .new_wakeup_listener(),
        };
        while let WakeHint::Signaled = this.wait(SUBSCRIPTION_PERIOD).await {}
        this
    }

    async fn assert_woken(&self) {
        assert_matches!(self.wait(SIGNAL_TIMEOUT).await, WakeHint::Signaled);
    }

    async fn assert_quiet(&self) {
        assert_matches!(self.wait(QUIET_PERIOD).await, WakeHint::Timeout);
    }

    async fn wait(&self, timeout: Duration) -> WakeHint {
        self.listener
            .wait_wake(timeout, Duration::ZERO)
            .await
            .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
