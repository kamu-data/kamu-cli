// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::fmt::Debug;

use database_common::testing::{
    OpenTransaction,
    RacingTransactionOutcome,
    in_committed_transaction,
    race_transactions,
};
use dill::Catalog;
use kamu_task_system::*;
use pretty_assertions::assert_eq;

use crate::{Entry, QueueHarness};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Enqueue and claim
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_queue_empty(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    assert_eq!(queue.claim("Probe").await, None);
    assert_eq!(queue.repo.stats().await.unwrap(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_enqueue_returns_unclaimed_entry(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let new_entry = Entry::of("Probe")
        .key("dataset-1")
        .priority(5)
        .into_new_entry();

    let entry = queue
        .repo
        .enqueue(new_entry.clone(), QueueHarness::at(1))
        .await
        .unwrap();

    assert_eq!(entry.task_id, new_entry.task_id);
    assert_eq!(entry.task_kind, new_entry.task_kind);
    assert_eq!(entry.concurrency_key, new_entry.concurrency_key);
    assert_eq!(entry.priority, new_entry.priority);
    assert_eq!(entry.enqueued_at, QueueHarness::at(1));
    assert_eq!(entry.reschedule_attempts, 0);
    assert_eq!(entry.claim, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_enqueue_same_task_twice(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let new_entry = Entry::of("Probe").into_new_entry();
    queue
        .repo
        .enqueue(new_entry.clone(), QueueHarness::at(0))
        .await
        .unwrap();

    let result = queue
        .repo
        .enqueue(new_entry.clone(), QueueHarness::at(1))
        .await;

    assert_matches!(
        result,
        Err(EnqueueTaskError::AlreadyQueued(TaskAlreadyQueuedError { task_id }))
            if task_id == new_entry.task_id
    );
    // The duplicate leaves the transaction usable
    let other = queue.enqueue(Entry::of("Probe")).await;
    assert_eq!(
        queue.claim_all("Probe").await,
        vec![new_entry.task_id, other.task_id]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_claim_sets_claim(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let enqueued = queue.enqueue(Entry::of("Probe")).await;

    let claimed = queue.claim("Probe").await.unwrap();

    assert_eq!(claimed.task_id, enqueued.task_id);
    assert_eq!(claimed.sequence, enqueued.sequence);
    let claim = claimed.claim.unwrap();
    assert_eq!(claim.worker_id, QueueHarness::worker());
    assert_eq!(claim.claimed_at, QueueHarness::at(30));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_claim_by_priority_then_fifo(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let low_first = queue.enqueue(Entry::of("Probe")).await;
    let high_first = queue.enqueue(Entry::of("Probe").priority(10)).await;
    let low_second = queue.enqueue(Entry::of("Probe")).await;
    let high_second = queue.enqueue(Entry::of("Probe").priority(10)).await;

    assert_eq!(
        queue.claim_all("Probe").await,
        vec![
            high_first.task_id,
            high_second.task_id,
            low_first.task_id,
            low_second.task_id,
        ]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_claim_only_own_kind(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let probe = queue.enqueue(Entry::of("Probe")).await;
    let transform = queue.enqueue(Entry::of("Transform")).await;

    assert_eq!(queue.claim_all("Transform").await, vec![transform.task_id]);
    assert_eq!(queue.claim_all("Probe").await, vec![probe.task_id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Concurrency keys
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Only the oldest entry of a key is a candidate, whatever its kind, and only
/// while no entry of the key is claimed
pub async fn test_claim_head_of_line_within_key(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let first = queue.enqueue(Entry::of("Transform").key("dataset-1")).await;
    let second = queue
        .enqueue(Entry::of("Compaction").key("dataset-1"))
        .await;
    let third = queue.enqueue(Entry::of("Transform").key("dataset-1")).await;

    // The older `Transform` holds back the `Compaction`
    assert_eq!(queue.claim("Compaction").await, None);

    let first_claimed = queue.claim("Transform").await.unwrap();
    assert_eq!(first_claimed.task_id, first.task_id);
    // The key is claimed
    assert_eq!(queue.claim("Transform").await, None);
    assert_eq!(queue.claim("Compaction").await, None);

    queue
        .repo
        .complete(&QueueHarness::token(&first_claimed))
        .await
        .unwrap();
    // The `Compaction` is the head now, and holds back the younger `Transform`
    assert_eq!(queue.claim("Transform").await, None);
    let second_claimed = queue.claim("Compaction").await.unwrap();
    assert_eq!(second_claimed.task_id, second.task_id);

    queue
        .repo
        .complete(&QueueHarness::token(&second_claimed))
        .await
        .unwrap();
    assert_eq!(queue.claim_all("Transform").await, vec![third.task_id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_claim_head_of_line_overrides_priority(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let older = queue.enqueue(Entry::of("Probe").key("dataset-1")).await;
    queue
        .enqueue(Entry::of("Probe").key("dataset-1").priority(10))
        .await;

    assert_eq!(queue.claim_all("Probe").await, vec![older.task_id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A claimed key holds back only its own entries
pub async fn test_claim_other_keys_and_keyless_entries(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    queue.enqueue(Entry::of("Probe").key("dataset-1")).await;
    queue.claim("Probe").await.unwrap();
    queue.enqueue(Entry::of("Probe").key("dataset-1")).await;
    let keyless = queue.enqueue(Entry::of("Probe")).await;
    let other_key = queue.enqueue(Entry::of("Probe").key("dataset-2")).await;
    let keyless_too = queue.enqueue(Entry::of("Probe")).await;

    assert_eq!(
        queue.claim_all("Probe").await,
        vec![keyless.task_id, other_key.task_id, keyless_too.task_id]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_claim_skips_skipped_entries(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let skipped_head = queue.enqueue(Entry::of("Probe").key("dataset-1")).await;
    queue.enqueue(Entry::of("Probe").key("dataset-1")).await;
    let skipped_keyless = queue.enqueue(Entry::of("Probe")).await;
    let other_key = queue.enqueue(Entry::of("Probe").key("dataset-2")).await;

    let claimed = queue
        .claim_skipping("Probe", &[&skipped_head, &skipped_keyless])
        .await;
    assert_eq!(claimed.map(|entry| entry.task_id), Some(other_key.task_id));

    // A skipped head still holds back the later entries of its key
    assert_eq!(
        queue
            .claim_skipping("Probe", &[&skipped_head, &skipped_keyless])
            .await,
        None
    );
    assert_eq!(
        queue.claim("Probe").await.map(|entry| entry.task_id),
        Some(skipped_head.task_id)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Claims
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_verify_claim(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    queue.enqueue(Entry::of("Probe")).await;
    let claimed = queue.claim("Probe").await.unwrap();

    assert!(
        queue
            .repo
            .verify_claim(&QueueHarness::token(&claimed))
            .await
            .unwrap()
    );
    assert!(
        !queue
            .repo
            .verify_claim(&ClaimToken::new_random())
            .await
            .unwrap()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A requeued entry is claimable at once, keeps its place at the head of its
/// key, and counts a reschedule attempt only when asked
pub async fn test_requeue_keeps_place(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let head = queue.enqueue(Entry::of("Probe").key("dataset-1")).await;
    queue.enqueue(Entry::of("Probe").key("dataset-1")).await;

    let claimed = queue.claim("Probe").await.unwrap();
    let requeued = queue
        .repo
        .requeue(&QueueHarness::token(&claimed), false)
        .await
        .unwrap();
    assert_eq!(requeued.claim, None);
    assert_eq!(requeued.sequence, head.sequence);
    assert_eq!(requeued.reschedule_attempts, 0);

    let claimed = queue.claim("Probe").await.unwrap();
    assert_eq!(claimed.task_id, head.task_id);
    let requeued = queue
        .repo
        .requeue(&QueueHarness::token(&claimed), true)
        .await
        .unwrap();
    assert_eq!(requeued.reschedule_attempts, 1);

    let claimed = queue.claim("Probe").await.unwrap();
    assert_eq!(claimed.task_id, head.task_id);
    assert_eq!(claimed.reschedule_attempts, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A token stops working once its claim ends, even when the task is claimed
/// again
pub async fn test_stale_claim_token(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    queue.enqueue(Entry::of("Probe")).await;
    let stale = QueueHarness::token(&queue.claim("Probe").await.unwrap());
    queue.repo.requeue(&stale, false).await.unwrap();
    let current = QueueHarness::token(&queue.claim("Probe").await.unwrap());

    assert!(!queue.repo.verify_claim(&stale).await.unwrap());
    assert_matches!(
        queue.repo.requeue(&stale, true).await,
        Err(RequeueTaskError::ClaimNotHeld(ClaimNotHeldError { claim_token })) if claim_token == stale
    );
    assert_matches!(
        queue.repo.complete(&stale).await,
        Err(CompleteTaskError::ClaimNotHeld(ClaimNotHeldError { claim_token })) if claim_token == stale
    );
    assert!(queue.repo.verify_claim(&current).await.unwrap());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_list_claimed_by_kind(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let probe_first = queue.enqueue(Entry::of("Probe")).await;
    let probe_second = queue.enqueue(Entry::of("Probe")).await;
    queue.enqueue(Entry::of("Probe").key("dataset-1")).await;
    let transform = queue.enqueue(Entry::of("Transform")).await;
    queue.claim("Probe").await.unwrap();
    queue.claim("Probe").await.unwrap();
    queue.claim("Transform").await.unwrap();

    assert_eq!(
        queue.claimed_task_ids("Probe").await,
        vec![probe_first.task_id, probe_second.task_id]
    );
    assert_eq!(
        queue.claimed_task_ids("Transform").await,
        vec![transform.task_id]
    );
    assert_eq!(queue.claimed_task_ids("Compaction").await, vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Deletion
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_complete_deletes_entry(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let entry = queue.enqueue(Entry::of("Probe")).await;
    let claimed = queue.claim("Probe").await.unwrap();

    queue
        .repo
        .complete(&QueueHarness::token(&claimed))
        .await
        .unwrap();

    assert_eq!(queue.claimed_task_ids("Probe").await, vec![]);
    assert_eq!(queue.claim("Probe").await, None);
    assert_matches!(
        queue.repo.remove(&entry.task_id).await,
        Err(RemoveTaskError::NotQueued(_))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_remove(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let queued = queue.enqueue(Entry::of("Probe")).await;
    let running = queue.enqueue(Entry::of("Transform")).await;
    queue.claim("Transform").await.unwrap();

    queue.repo.remove(&queued.task_id).await.unwrap();

    assert_eq!(queue.claim("Probe").await, None);
    assert_matches!(
        queue.repo.remove(&queued.task_id).await,
        Err(RemoveTaskError::NotQueued(TaskNotQueuedError { task_id })) if task_id == queued.task_id
    );
    assert_matches!(
        queue.repo.remove(&running.task_id).await,
        Err(RemoveTaskError::Claimed(TaskClaimedError { task_id })) if task_id == running.task_id
    );
    assert_eq!(
        queue.claimed_task_ids("Transform").await,
        vec![running.task_id]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Removing the head of a key makes the next entry of the key claimable
pub async fn test_remove_head_releases_key(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    let head = queue.enqueue(Entry::of("Transform").key("dataset-1")).await;
    let next = queue
        .enqueue(Entry::of("Compaction").key("dataset-1"))
        .await;

    queue.repo.remove(&head.task_id).await.unwrap();

    assert_eq!(queue.claim_all("Compaction").await, vec![next.task_id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Stats
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_stats(catalog: &Catalog) {
    let queue = QueueHarness::new(catalog);
    queue
        .enqueue(Entry::of("Transform").enqueued_at(QueueHarness::at(5)))
        .await;
    queue
        .enqueue(Entry::of("Transform").enqueued_at(QueueHarness::at(1)))
        .await;
    queue
        .enqueue(Entry::of("Transform").enqueued_at(QueueHarness::at(3)))
        .await;
    queue
        .enqueue(Entry::of("Probe").enqueued_at(QueueHarness::at(2)))
        .await;
    // The oldest `Transform` runs, so the oldest wait is the next one's
    let running = queue.claim("Transform").await.unwrap();
    assert_eq!(running.enqueued_at, QueueHarness::at(5));
    queue.claim("Probe").await.unwrap();

    assert_eq!(
        queue.repo.stats().await.unwrap(),
        vec![
            TaskKindQueueStats {
                task_kind: QueueHarness::kind("Probe"),
                queued: 0,
                claimed: 1,
                oldest_queued_at: None,
            },
            TaskKindQueueStats {
                task_kind: QueueHarness::kind("Transform"),
                queued: 2,
                claimed: 1,
                oldest_queued_at: Some(QueueHarness::at(1)),
            },
        ]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Races, each opening its own transactions
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Two workers claim the only entry: one claim
pub async fn test_claim_one_entry_in_concurrent_transactions(catalog: &Catalog) {
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Probe"))
            .await;
    })
    .await;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            QueueHarness::new(&catalog).claim("Probe").await.unwrap();
        },
        |catalog| async move { QueueHarness::new(&catalog).claim_racing("Probe").await },
    )
    .await;

    assert_not_committed(&outcome);
    assert_eq!(QueueHarness::committed_claims(catalog, "Probe").await, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Two workers each see a different head of one key, which happens when an
/// older entry commits after a younger one was claimed: the unique index lets
/// only one of them claim
pub async fn test_claim_one_key_in_concurrent_transactions(catalog: &Catalog) {
    // The older entry takes its sequence first, but commits second
    let older = OpenTransaction::begin(catalog).await;
    QueueHarness::new(older.catalog())
        .enqueue(Entry::of("Transform").key("dataset-1"))
        .await;
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Compaction").key("dataset-1"))
            .await;
    })
    .await;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            // The older entry is not visible yet: the `Compaction` is the head
            QueueHarness::new(&catalog)
                .claim("Compaction")
                .await
                .unwrap();
            older.commit().await;
        },
        // The `Transform` is the head now, and the `Compaction` claim is not
        // visible yet
        |catalog| async move { QueueHarness::new(&catalog).claim_racing("Transform").await },
    )
    .await;

    assert_not_committed(&outcome);
    assert_eq!(
        QueueHarness::committed_claims(catalog, "Compaction").await,
        1
    );
    assert_eq!(
        QueueHarness::committed_claims(catalog, "Transform").await,
        0
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Workers of two kinds claim entries of two keys: both claims
pub async fn test_claim_two_keys_in_concurrent_transactions(catalog: &Catalog) {
    in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Transform").key("dataset-1"))
            .await;
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Compaction").key("dataset-2"))
            .await;
    })
    .await;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            QueueHarness::new(&catalog)
                .claim("Transform")
                .await
                .unwrap();
        },
        |catalog| async move { QueueHarness::new(&catalog).claim_racing("Compaction").await },
    )
    .await;

    assert_matches!(outcome, RacingTransactionOutcome::Committed);
    assert_eq!(
        QueueHarness::committed_claims(catalog, "Transform").await,
        1
    );
    assert_eq!(
        QueueHarness::committed_claims(catalog, "Compaction").await,
        1
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A cancellation removes a queued entry while a worker claims it: the claim
/// that commits first wins, and the entry stays claimed
pub async fn test_remove_while_claimed_in_concurrent_transactions(catalog: &Catalog) {
    let entry = in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Probe"))
            .await
    })
    .await;

    let task_id = entry.task_id;
    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            QueueHarness::new(&catalog).claim("Probe").await.unwrap();
        },
        move |catalog| async move { QueueHarness::new(&catalog).repo.remove(&task_id).await },
    )
    .await;

    assert_not_committed(&outcome);
    assert_eq!(QueueHarness::committed_claims(catalog, "Probe").await, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A worker verifies its claim while the claim is requeued: the verification
/// never succeeds in a transaction that commits after the requeue
pub async fn test_verify_claim_while_requeued_in_concurrent_transactions(catalog: &Catalog) {
    let claimed = in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Probe"))
            .await;
        QueueHarness::new(&catalog).claim("Probe").await.unwrap()
    })
    .await;

    let claim_token = QueueHarness::token(&claimed);
    let outcome = race_transactions(
        catalog,
        move |catalog| async move {
            QueueHarness::new(&catalog)
                .repo
                .requeue(&claim_token, true)
                .await
                .unwrap();
        },
        move |catalog| async move {
            if QueueHarness::new(&catalog)
                .repo
                .verify_claim(&claim_token)
                .await
                .unwrap()
            {
                Ok(())
            } else {
                Err(ClaimNotHeldError { claim_token })
            }
        },
    )
    .await;

    assert_not_committed(&outcome);
    assert_eq!(QueueHarness::committed_claims(catalog, "Probe").await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A requeue waits for a transaction that verified the claim, then applies
pub async fn test_requeue_after_verified_claim_in_concurrent_transactions(catalog: &Catalog) {
    let claimed = in_committed_transaction(catalog, |catalog| async move {
        QueueHarness::new(&catalog)
            .enqueue(Entry::of("Probe"))
            .await;
        QueueHarness::new(&catalog).claim("Probe").await.unwrap()
    })
    .await;

    let claim_token = QueueHarness::token(&claimed);
    let outcome = race_transactions(
        catalog,
        move |catalog| async move {
            assert!(
                QueueHarness::new(&catalog)
                    .repo
                    .verify_claim(&claim_token)
                    .await
                    .unwrap()
            );
        },
        move |catalog| async move {
            QueueHarness::new(&catalog)
                .repo
                .requeue(&claim_token, true)
                .await
                .map(|_| ())
        },
    )
    .await;

    assert_matches!(outcome, RacingTransactionOutcome::Committed);
    assert_eq!(QueueHarness::committed_claims(catalog, "Probe").await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The second transaction never commits: Postgres fails its write once the
/// first commits, the in-memory transactions fail its commit
fn assert_not_committed<E: Debug>(outcome: &RacingTransactionOutcome<E>) {
    assert_matches!(
        outcome,
        RacingTransactionOutcome::FailedAtWrite(_) | RacingTransactionOutcome::FailedAtCommit(_)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
