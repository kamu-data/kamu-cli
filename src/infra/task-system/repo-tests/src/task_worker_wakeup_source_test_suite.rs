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

use database_common::testing::in_committed_transaction;
use dill::Catalog;
use kamu_task_system::*;
use pretty_assertions::assert_eq;
use wakeup_listener::{WakeHint, WakeupListener};

use crate::{Entry, QueueHarness};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const KINDS: [&str; 3] = ["Compaction", "Probe", "Transform"];

/// For a signal that is expected: ends as soon as it comes
pub(crate) const SIGNAL_TIMEOUT: Duration = Duration::from_secs(5);

/// For signals that are not expected. Longer than the SQLite polling interval of
/// the test harnesses
pub(crate) const QUIET_PERIOD: Duration = Duration::from_millis(150);

/// For the signals of a subscription, which include those of a reconnect
pub(crate) const SUBSCRIPTION_PERIOD: Duration = Duration::from_millis(500);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Every change that can make an entry claimable wakes the agents of exactly
/// the kinds that may claim it now. The storage commits each step before the
/// listeners are checked
pub async fn test_wakeups_per_kind(catalog: &Catalog) {
    let listeners = KindListeners::subscribe(catalog).await;

    // An enqueue wakes its own kind, even behind an older entry of its key
    QueueHarness::enqueue_committed(catalog, Entry::of("Transform").key("dataset-1")).await;
    listeners.assert_woken(&["Transform"]).await;
    QueueHarness::enqueue_committed(catalog, Entry::of("Compaction").key("dataset-1")).await;
    listeners.assert_woken(&["Compaction"]).await;

    // A claim makes nothing claimable
    let claimed = QueueHarness::claim_committed(catalog, "Transform").await;
    listeners.assert_woken(&[]).await;

    // A requeue wakes its own kind and every kind left on its key
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .repo
            .requeue(&QueueHarness::token(&claimed), false)
            .await
            .unwrap();
    })
    .await;
    listeners.assert_woken(&["Compaction", "Transform"]).await;

    // Completing an entry wakes every kind left on its key
    let claimed = QueueHarness::claim_committed(catalog, "Transform").await;
    listeners.assert_woken(&[]).await;
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .repo
            .complete(&QueueHarness::token(&claimed))
            .await
            .unwrap();
    })
    .await;
    listeners.assert_woken(&["Compaction"]).await;

    // Removing an entry does the same, including kinds behind the next head:
    // a concurrent deletion of that head would leave them unsignalled
    let head = in_committed_transaction(catalog, |catalog| async move {
        let head = QueueHarness::new(&catalog)
            .enqueue(Entry::of("Probe").key("dataset-2"))
            .await;
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Transform").key("dataset-2"))
            .await;
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Compaction").key("dataset-2"))
            .await;
        head
    })
    .await;
    listeners
        .assert_woken(&["Compaction", "Probe", "Transform"])
        .await;
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .repo
            .remove(&head.task_id)
            .await
            .unwrap();
    })
    .await;
    listeners.assert_woken(&["Compaction", "Transform"]).await;

    // Deleting an entry without a key makes nothing claimable
    let keyless = QueueHarness::enqueue_committed(catalog, Entry::of("Probe")).await;
    listeners.assert_woken(&["Probe"]).await;
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .repo
            .remove(&keyless.task_id)
            .await
            .unwrap();
    })
    .await;
    listeners.assert_woken(&[]).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// One listener per kind in [`KINDS`], as each kind's worker agent holds
struct KindListeners {
    listeners: Vec<(&'static str, Box<dyn WakeupListener>)>,
}

impl KindListeners {
    /// Listeners with every signal of their subscription consumed
    async fn subscribe(catalog: &Catalog) -> Self {
        let wakeup_source = catalog.get_one::<dyn TaskWorkerWakeupSource>().unwrap();
        let listeners = KINDS
            .into_iter()
            .map(|task_kind| {
                let listener =
                    wakeup_source.new_wakeup_listener(&QueueHarness::kind(task_kind), "test");
                (task_kind, listener)
            })
            .collect();
        let this = Self { listeners };

        // A subscription signals its listener, and in Postgres one more makes
        // the hub reconnect, which signals every listener
        while !this.woken_within(SUBSCRIPTION_PERIOD).await.is_empty() {}
        this
    }

    /// Checks that each of the kinds was signalled once since the last call, and
    /// no other kind was
    async fn assert_woken(&self, expected: &[&str]) {
        for (task_kind, listener) in &self.listeners {
            if expected.contains(task_kind) {
                let hint = Self::wait(listener.as_ref(), SIGNAL_TIMEOUT).await;
                assert_matches!(hint, WakeHint::Signaled, "{task_kind} was not woken");
            }
        }
        assert_eq!(self.woken_within(QUIET_PERIOD).await, Vec::<&str>::new());
    }

    /// The kinds signalled before `timeout`, in the order of [`KINDS`]
    async fn woken_within(&self, timeout: Duration) -> Vec<&'static str> {
        let hints = futures::future::join_all(
            self.listeners
                .iter()
                .map(|(_, listener)| Self::wait(listener.as_ref(), timeout)),
        )
        .await;

        self.listeners
            .iter()
            .zip(hints)
            .filter(|(_, hint)| match hint {
                WakeHint::Signaled => true,
                WakeHint::Timeout => false,
            })
            .map(|((task_kind, _), _)| *task_kind)
            .collect()
    }

    async fn wait(listener: &dyn WakeupListener, timeout: Duration) -> WakeHint {
        listener.wait_wake(timeout, Duration::ZERO).await.unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
