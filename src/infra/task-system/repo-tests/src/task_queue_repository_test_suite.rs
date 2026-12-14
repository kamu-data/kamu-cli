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

use crate::{
    Entry,
    at,
    claim,
    claim_all,
    claim_skipping,
    claimed_task_ids,
    kind,
    repo,
    token,
    worker,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Enqueue and claim
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_queue_empty(catalog: &Catalog) {
    assert_eq!(claim(catalog, "Probe").await, None);
    assert_eq!(repo(catalog).stats().await.unwrap(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_enqueue_returns_unclaimed_entry(catalog: &Catalog) {
    let new_entry = Entry::of("Probe")
        .key("dataset-1")
        .priority(5)
        .into_new_entry();

    let entry = repo(catalog)
        .enqueue(new_entry.clone(), at(1))
        .await
        .unwrap();

    assert_eq!(entry.task_id, new_entry.task_id);
    assert_eq!(entry.task_kind, new_entry.task_kind);
    assert_eq!(entry.concurrency_key, new_entry.concurrency_key);
    assert_eq!(entry.priority, new_entry.priority);
    assert_eq!(entry.enqueued_at, at(1));
    assert_eq!(entry.reschedule_attempts, 0);
    assert_eq!(entry.claim, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_enqueue_same_task_twice(catalog: &Catalog) {
    let new_entry = Entry::of("Probe").into_new_entry();
    repo(catalog)
        .enqueue(new_entry.clone(), at(0))
        .await
        .unwrap();

    let result = repo(catalog).enqueue(new_entry.clone(), at(1)).await;

    assert_matches!(
        result,
        Err(EnqueueTaskError::AlreadyQueued(TaskAlreadyQueuedError { task_id }))
            if task_id == new_entry.task_id
    );
    // The duplicate leaves the transaction usable
    let other = Entry::of("Probe").enqueue(catalog).await;
    assert_eq!(
        claim_all(catalog, "Probe").await,
        vec![new_entry.task_id, other.task_id]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_claim_sets_claim(catalog: &Catalog) {
    let enqueued = Entry::of("Probe").enqueue(catalog).await;

    let claimed = claim(catalog, "Probe").await.unwrap();

    assert_eq!(claimed.task_id, enqueued.task_id);
    assert_eq!(claimed.sequence, enqueued.sequence);
    let claim = claimed.claim.unwrap();
    assert_eq!(claim.worker_id, worker());
    assert_eq!(claim.claimed_at, at(30));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_claim_by_priority_then_fifo(catalog: &Catalog) {
    let low_first = Entry::of("Probe").enqueue(catalog).await;
    let high_first = Entry::of("Probe").priority(10).enqueue(catalog).await;
    let low_second = Entry::of("Probe").enqueue(catalog).await;
    let high_second = Entry::of("Probe").priority(10).enqueue(catalog).await;

    assert_eq!(
        claim_all(catalog, "Probe").await,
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
    let probe = Entry::of("Probe").enqueue(catalog).await;
    let transform = Entry::of("Transform").enqueue(catalog).await;

    assert_eq!(
        claim_all(catalog, "Transform").await,
        vec![transform.task_id]
    );
    assert_eq!(claim_all(catalog, "Probe").await, vec![probe.task_id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Concurrency keys
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Only the oldest entry of a key is a candidate, whatever its kind, and only
/// while no entry of the key is claimed
pub async fn test_claim_head_of_line_within_key(catalog: &Catalog) {
    let first = Entry::of("Transform")
        .key("dataset-1")
        .enqueue(catalog)
        .await;
    let second = Entry::of("Compaction")
        .key("dataset-1")
        .enqueue(catalog)
        .await;
    let third = Entry::of("Transform")
        .key("dataset-1")
        .enqueue(catalog)
        .await;

    // The older `Transform` holds back the `Compaction`
    assert_eq!(claim(catalog, "Compaction").await, None);

    let first_claimed = claim(catalog, "Transform").await.unwrap();
    assert_eq!(first_claimed.task_id, first.task_id);
    // The key is claimed
    assert_eq!(claim(catalog, "Transform").await, None);
    assert_eq!(claim(catalog, "Compaction").await, None);

    repo(catalog)
        .complete(&token(&first_claimed))
        .await
        .unwrap();
    // The `Compaction` is the head now, and holds back the younger `Transform`
    assert_eq!(claim(catalog, "Transform").await, None);
    let second_claimed = claim(catalog, "Compaction").await.unwrap();
    assert_eq!(second_claimed.task_id, second.task_id);

    repo(catalog)
        .complete(&token(&second_claimed))
        .await
        .unwrap();
    assert_eq!(claim_all(catalog, "Transform").await, vec![third.task_id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_claim_head_of_line_overrides_priority(catalog: &Catalog) {
    let older = Entry::of("Probe").key("dataset-1").enqueue(catalog).await;
    Entry::of("Probe")
        .key("dataset-1")
        .priority(10)
        .enqueue(catalog)
        .await;

    assert_eq!(claim_all(catalog, "Probe").await, vec![older.task_id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A claimed key holds back only its own entries
pub async fn test_claim_other_keys_and_keyless_entries(catalog: &Catalog) {
    Entry::of("Probe").key("dataset-1").enqueue(catalog).await;
    claim(catalog, "Probe").await.unwrap();
    Entry::of("Probe").key("dataset-1").enqueue(catalog).await;
    let keyless = Entry::of("Probe").enqueue(catalog).await;
    let other_key = Entry::of("Probe").key("dataset-2").enqueue(catalog).await;
    let keyless_too = Entry::of("Probe").enqueue(catalog).await;

    assert_eq!(
        claim_all(catalog, "Probe").await,
        vec![keyless.task_id, other_key.task_id, keyless_too.task_id]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_claim_skips_skipped_entries(catalog: &Catalog) {
    let skipped_head = Entry::of("Probe").key("dataset-1").enqueue(catalog).await;
    Entry::of("Probe").key("dataset-1").enqueue(catalog).await;
    let skipped_keyless = Entry::of("Probe").enqueue(catalog).await;
    let other_key = Entry::of("Probe").key("dataset-2").enqueue(catalog).await;

    let claimed = claim_skipping(catalog, "Probe", &[&skipped_head, &skipped_keyless]).await;
    assert_eq!(claimed.map(|entry| entry.task_id), Some(other_key.task_id));

    // A skipped head still holds back the later entries of its key
    assert_eq!(
        claim_skipping(catalog, "Probe", &[&skipped_head, &skipped_keyless]).await,
        None
    );
    assert_eq!(
        claim(catalog, "Probe").await.map(|entry| entry.task_id),
        Some(skipped_head.task_id)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Claims
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_verify_claim(catalog: &Catalog) {
    Entry::of("Probe").enqueue(catalog).await;
    let claimed = claim(catalog, "Probe").await.unwrap();

    assert!(repo(catalog).verify_claim(&token(&claimed)).await.unwrap());
    assert!(
        !repo(catalog)
            .verify_claim(&ClaimToken::new_random())
            .await
            .unwrap()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A requeued entry is claimable at once, keeps its place at the head of its
/// key, and counts a reschedule attempt only when asked
pub async fn test_requeue_keeps_place(catalog: &Catalog) {
    let head = Entry::of("Probe").key("dataset-1").enqueue(catalog).await;
    Entry::of("Probe").key("dataset-1").enqueue(catalog).await;

    let claimed = claim(catalog, "Probe").await.unwrap();
    let requeued = repo(catalog)
        .requeue(&token(&claimed), false)
        .await
        .unwrap();
    assert_eq!(requeued.claim, None);
    assert_eq!(requeued.sequence, head.sequence);
    assert_eq!(requeued.reschedule_attempts, 0);

    let claimed = claim(catalog, "Probe").await.unwrap();
    assert_eq!(claimed.task_id, head.task_id);
    let requeued = repo(catalog).requeue(&token(&claimed), true).await.unwrap();
    assert_eq!(requeued.reschedule_attempts, 1);

    let claimed = claim(catalog, "Probe").await.unwrap();
    assert_eq!(claimed.task_id, head.task_id);
    assert_eq!(claimed.reschedule_attempts, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A token stops working once its claim ends, even when the task is claimed
/// again
pub async fn test_stale_claim_token(catalog: &Catalog) {
    Entry::of("Probe").enqueue(catalog).await;
    let stale = token(&claim(catalog, "Probe").await.unwrap());
    repo(catalog).requeue(&stale, false).await.unwrap();
    let current = token(&claim(catalog, "Probe").await.unwrap());

    assert!(!repo(catalog).verify_claim(&stale).await.unwrap());
    assert_matches!(
        repo(catalog).requeue(&stale, true).await,
        Err(RequeueTaskError::ClaimNotHeld(ClaimNotHeldError { claim_token })) if claim_token == stale
    );
    assert_matches!(
        repo(catalog).complete(&stale).await,
        Err(CompleteTaskError::ClaimNotHeld(ClaimNotHeldError { claim_token })) if claim_token == stale
    );
    assert!(repo(catalog).verify_claim(&current).await.unwrap());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_list_claimed_by_kind(catalog: &Catalog) {
    let probe_first = Entry::of("Probe").enqueue(catalog).await;
    let probe_second = Entry::of("Probe").enqueue(catalog).await;
    Entry::of("Probe").key("dataset-1").enqueue(catalog).await;
    let transform = Entry::of("Transform").enqueue(catalog).await;
    claim(catalog, "Probe").await.unwrap();
    claim(catalog, "Probe").await.unwrap();
    claim(catalog, "Transform").await.unwrap();

    assert_eq!(
        claimed_task_ids(catalog, "Probe").await,
        vec![probe_first.task_id, probe_second.task_id]
    );
    assert_eq!(
        claimed_task_ids(catalog, "Transform").await,
        vec![transform.task_id]
    );
    assert_eq!(claimed_task_ids(catalog, "Compaction").await, vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Deletion
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_complete_deletes_entry(catalog: &Catalog) {
    let entry = Entry::of("Probe").enqueue(catalog).await;
    let claimed = claim(catalog, "Probe").await.unwrap();

    repo(catalog).complete(&token(&claimed)).await.unwrap();

    assert_eq!(claimed_task_ids(catalog, "Probe").await, vec![]);
    assert_eq!(claim(catalog, "Probe").await, None);
    assert_matches!(
        repo(catalog).remove(&entry.task_id).await,
        Err(RemoveTaskError::NotQueued(_))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_remove(catalog: &Catalog) {
    let queued = Entry::of("Probe").enqueue(catalog).await;
    let running = Entry::of("Transform").enqueue(catalog).await;
    claim(catalog, "Transform").await.unwrap();

    repo(catalog).remove(&queued.task_id).await.unwrap();

    assert_eq!(claim(catalog, "Probe").await, None);
    assert_matches!(
        repo(catalog).remove(&queued.task_id).await,
        Err(RemoveTaskError::NotQueued(TaskNotQueuedError { task_id })) if task_id == queued.task_id
    );
    assert_matches!(
        repo(catalog).remove(&running.task_id).await,
        Err(RemoveTaskError::Claimed(TaskClaimedError { task_id })) if task_id == running.task_id
    );
    assert_eq!(
        claimed_task_ids(catalog, "Transform").await,
        vec![running.task_id]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Removing the head of a key makes the next entry of the key claimable
pub async fn test_remove_head_releases_key(catalog: &Catalog) {
    let head = Entry::of("Transform")
        .key("dataset-1")
        .enqueue(catalog)
        .await;
    let next = Entry::of("Compaction")
        .key("dataset-1")
        .enqueue(catalog)
        .await;

    repo(catalog).remove(&head.task_id).await.unwrap();

    assert_eq!(claim_all(catalog, "Compaction").await, vec![next.task_id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Stats
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_stats(catalog: &Catalog) {
    Entry::of("Transform")
        .enqueued_at(at(5))
        .enqueue(catalog)
        .await;
    Entry::of("Transform")
        .enqueued_at(at(1))
        .enqueue(catalog)
        .await;
    Entry::of("Transform")
        .enqueued_at(at(3))
        .enqueue(catalog)
        .await;
    Entry::of("Probe").enqueued_at(at(2)).enqueue(catalog).await;
    // The oldest `Transform` runs, so the oldest wait is the next one's
    let running = claim(catalog, "Transform").await.unwrap();
    assert_eq!(running.enqueued_at, at(5));
    claim(catalog, "Probe").await.unwrap();

    assert_eq!(
        repo(catalog).stats().await.unwrap(),
        vec![
            TaskKindQueueStats {
                task_kind: kind("Probe"),
                queued: 0,
                claimed: 1,
                oldest_queued_at: None,
            },
            TaskKindQueueStats {
                task_kind: kind("Transform"),
                queued: 2,
                claimed: 1,
                oldest_queued_at: Some(at(1)),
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
        Entry::of("Probe").enqueue(&catalog).await;
    })
    .await;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            claim(&catalog, "Probe").await.unwrap();
        },
        |catalog| async move { claim_in(&catalog, "Probe").await },
    )
    .await;

    assert_not_committed(&outcome);
    assert_eq!(committed_claims(catalog, "Probe").await, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Two workers each see a different head of one key, which happens when an
/// older entry commits after a younger one was claimed: the unique index lets
/// only one of them claim
pub async fn test_claim_one_key_in_concurrent_transactions(catalog: &Catalog) {
    // The older entry takes its sequence first, but commits second
    let older = OpenTransaction::begin(catalog).await;
    Entry::of("Transform")
        .key("dataset-1")
        .enqueue(older.catalog())
        .await;
    in_committed_transaction(catalog, |catalog| async move {
        Entry::of("Compaction")
            .key("dataset-1")
            .enqueue(&catalog)
            .await;
    })
    .await;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            // The older entry is not visible yet: the `Compaction` is the head
            claim(&catalog, "Compaction").await.unwrap();
            older.commit().await;
        },
        // The `Transform` is the head now, and the `Compaction` claim is not
        // visible yet
        |catalog| async move { claim_in(&catalog, "Transform").await },
    )
    .await;

    assert_not_committed(&outcome);
    assert_eq!(committed_claims(catalog, "Compaction").await, 1);
    assert_eq!(committed_claims(catalog, "Transform").await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Workers of two kinds claim entries of two keys: both claims
pub async fn test_claim_two_keys_in_concurrent_transactions(catalog: &Catalog) {
    in_committed_transaction(catalog, |catalog| async move {
        Entry::of("Transform")
            .key("dataset-1")
            .enqueue(&catalog)
            .await;
        Entry::of("Compaction")
            .key("dataset-2")
            .enqueue(&catalog)
            .await;
    })
    .await;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            claim(&catalog, "Transform").await.unwrap();
        },
        |catalog| async move { claim_in(&catalog, "Compaction").await },
    )
    .await;

    assert_matches!(outcome, RacingTransactionOutcome::Committed);
    assert_eq!(committed_claims(catalog, "Transform").await, 1);
    assert_eq!(committed_claims(catalog, "Compaction").await, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A cancellation removes a queued entry while a worker claims it: the claim
/// that commits first wins, and the entry stays claimed
pub async fn test_remove_while_claimed_in_concurrent_transactions(catalog: &Catalog) {
    let entry = in_committed_transaction(catalog, |catalog| async move {
        Entry::of("Probe").enqueue(&catalog).await
    })
    .await;

    let task_id = entry.task_id;
    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            claim(&catalog, "Probe").await.unwrap();
        },
        move |catalog| async move { repo(&catalog).remove(&task_id).await },
    )
    .await;

    assert_not_committed(&outcome);
    assert_eq!(committed_claims(catalog, "Probe").await, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A worker verifies its claim while the claim is requeued: the verification
/// never succeeds in a transaction that commits after the requeue
pub async fn test_verify_claim_while_requeued_in_concurrent_transactions(catalog: &Catalog) {
    let claimed = in_committed_transaction(catalog, |catalog| async move {
        Entry::of("Probe").enqueue(&catalog).await;
        claim(&catalog, "Probe").await.unwrap()
    })
    .await;

    let claim_token = token(&claimed);
    let outcome = race_transactions(
        catalog,
        move |catalog| async move {
            repo(&catalog).requeue(&claim_token, true).await.unwrap();
        },
        move |catalog| async move {
            if repo(&catalog).verify_claim(&claim_token).await.unwrap() {
                Ok(())
            } else {
                Err(ClaimNotHeldError { claim_token })
            }
        },
    )
    .await;

    assert_not_committed(&outcome);
    assert_eq!(committed_claims(catalog, "Probe").await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A requeue waits for a transaction that verified the claim, then applies
pub async fn test_requeue_after_verified_claim_in_concurrent_transactions(catalog: &Catalog) {
    let claimed = in_committed_transaction(catalog, |catalog| async move {
        Entry::of("Probe").enqueue(&catalog).await;
        claim(&catalog, "Probe").await.unwrap()
    })
    .await;

    let claim_token = token(&claimed);
    let outcome = race_transactions(
        catalog,
        move |catalog| async move {
            assert!(repo(&catalog).verify_claim(&claim_token).await.unwrap());
        },
        move |catalog| async move { repo(&catalog).requeue(&claim_token, true).await.map(|_| ()) },
    )
    .await;

    assert_matches!(outcome, RacingTransactionOutcome::Committed);
    assert_eq!(committed_claims(catalog, "Probe").await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A claim for a racing transaction, which reports a lost race as its error
async fn claim_in(catalog: &Catalog, task_kind: &str) -> Result<(), ClaimTaskError> {
    let claimed = repo(catalog)
        .claim(&kind(task_kind), &worker(), at(30), &[])
        .await?;
    assert!(claimed.is_some());
    Ok(())
}

/// The second transaction never commits: Postgres fails its write once the
/// first commits, the in-memory transactions fail its commit
fn assert_not_committed<E: Debug>(outcome: &RacingTransactionOutcome<E>) {
    assert_matches!(
        outcome,
        RacingTransactionOutcome::FailedAtWrite(_) | RacingTransactionOutcome::FailedAtCommit(_)
    );
}

async fn committed_claims(catalog: &Catalog, task_kind: &'static str) -> usize {
    in_committed_transaction(catalog, |catalog| async move {
        claimed_task_ids(&catalog, task_kind).await.len()
    })
    .await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
