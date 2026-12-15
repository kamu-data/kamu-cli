// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use database_common::testing::in_committed_transaction;
use dill::Catalog;
use kamu_task_system::*;
use pretty_assertions::assert_eq;
use wakeup_listener::{WakeHint, WakeupListener};

use crate::{Entry, QueueHarness};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const KINDS: [&str; 3] = ["Compaction", "Probe", "Transform"];

/// Long enough for the SQLite polling of the test harnesses to notice a change
const WAIT_TIMEOUT: Duration = Duration::from_millis(500);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Every change that can make an entry claimable wakes the agents of exactly
/// the kinds that may claim it now. The storage commits each step before the
/// listeners are checked
pub async fn test_wakeups_per_kind(catalog: &Catalog) {
    let listeners = KindListeners::subscribe(catalog).await;

    // An enqueue wakes its own kind, even behind an older entry of its key
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Transform").key("dataset-1"))
            .await;
    })
    .await;
    assert_eq!(listeners.woken().await, vec!["Transform"]);
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Compaction").key("dataset-1"))
            .await;
    })
    .await;
    assert_eq!(listeners.woken().await, vec!["Compaction"]);

    // A claim makes nothing claimable
    let claimed = in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .claim("Transform")
            .await
            .unwrap()
    })
    .await;
    assert_eq!(listeners.woken().await, Vec::<&str>::new());

    // A requeue wakes its own kind and every kind left on its key
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .repo
            .requeue(&QueueHarness::token(&claimed), false)
            .await
            .unwrap();
    })
    .await;
    assert_eq!(listeners.woken().await, vec!["Compaction", "Transform"]);

    // Completing an entry wakes every kind left on its key
    let claimed = in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .claim("Transform")
            .await
            .unwrap()
    })
    .await;
    assert_eq!(listeners.woken().await, Vec::<&str>::new());
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .repo
            .complete(&QueueHarness::token(&claimed))
            .await
            .unwrap();
    })
    .await;
    assert_eq!(listeners.woken().await, vec!["Compaction"]);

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
    assert_eq!(
        listeners.woken().await,
        vec!["Compaction", "Probe", "Transform"]
    );
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .repo
            .remove(&head.task_id)
            .await
            .unwrap();
    })
    .await;
    assert_eq!(listeners.woken().await, vec!["Compaction", "Transform"]);

    // Deleting an entry without a key makes nothing claimable
    let keyless = in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Probe"))
            .await
    })
    .await;
    assert_eq!(listeners.woken().await, vec!["Probe"]);
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .repo
            .remove(&keyless.task_id)
            .await
            .unwrap();
    })
    .await;
    assert_eq!(listeners.woken().await, Vec::<&str>::new());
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
        while !this.woken().await.is_empty() {}
        this
    }

    /// The kinds signalled since the last call, in the order of [`KINDS`]
    async fn woken(&self) -> Vec<&'static str> {
        let hints = futures::future::join_all(
            self.listeners
                .iter()
                .map(|(_, listener)| Self::wait(listener.as_ref())),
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

    async fn wait(listener: &dyn WakeupListener) -> WakeHint {
        listener
            .wait_wake(WAIT_TIMEOUT, Duration::ZERO)
            .await
            .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
