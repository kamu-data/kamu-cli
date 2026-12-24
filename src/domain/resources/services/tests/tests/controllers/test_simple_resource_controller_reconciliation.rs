// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use kamu_resources::{DeclarativeResource, ResourcePhase};
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    TEST_RECONCILIATION_ERROR_CODE_REJECTED,
    TestConcurrentWrite,
    TestPayloadCondition,
    TestResourceReconcilerProvider,
};
use messaging_outbox::MockOutbox;

use crate::tests::utils::ResourceServiceLayerTestHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Tests: missing resources
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A message may name a resource purged since, which looks the same as one
/// never created
#[test_log::test(tokio::test)]
async fn test_process_does_nothing_for_a_resource_it_does_not_find() {
    let harness =
        ResourceServiceLayerTestHarness::dispatching(TestResourceReconcilerProvider::Stub);

    let id = harness.allocate_resource_id().await;

    assert_matches!(harness.process(&id).await, Ok(()));
    assert!(harness.get_snapshot_by_id(&id).await.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Tests: state transitions
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reconcile_success_transitions_resource_to_ready() {
    let harness =
        ResourceServiceLayerTestHarness::dispatching(TestResourceReconcilerProvider::Stub);

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.process(&id).await.unwrap();

    let snapshot = harness.get_snapshot_by_id(&id).await.unwrap();
    let status = snapshot.basic_status().unwrap();

    assert_eq!(status.phase, ResourcePhase::Ready);
    assert_eq!(snapshot.headers.generation, 1);
    assert_eq!(
        snapshot.headers.status_generation, 3,
        "one status update when reconciliation starts, one with its outcome"
    );
    assert_eq!(status.observed_generation, Some(1));
    assert!(
        status.reconciled_at.is_some(),
        "status.reconciledAt must be set after successful reconcile"
    );

    BaseResourceServiceHarness::assert_reconciliation_error(&status, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_non_transient_failure_transitions_resource_to_failed_and_is_done() {
    let harness =
        ResourceServiceLayerTestHarness::dispatching(TestResourceReconcilerProvider::Rejecting);

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    // Retrying does not help, so the controller waits for the resource to
    // change
    harness.process(&id).await.unwrap();

    let snapshot = harness.get_snapshot_by_id(&id).await.unwrap();
    let status = snapshot.basic_status().unwrap();

    assert_eq!(status.phase, ResourcePhase::Failed);
    assert_eq!(snapshot.headers.generation, 1);
    assert_eq!(status.observed_generation, Some(1));

    BaseResourceServiceHarness::assert_reconciliation_error(
        &status,
        Some(TEST_RECONCILIATION_ERROR_CODE_REJECTED),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transient_failure_is_recorded_and_returned_as_an_error() {
    let harness =
        ResourceServiceLayerTestHarness::dispatching(TestResourceReconcilerProvider::Failing);

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    // An error, so that the next start retries it
    let result = harness.process(&id).await;
    assert_matches!(result, Err(_), "expected an error, got: {result:?}");

    let snapshot = harness.get_snapshot_by_id(&id).await.unwrap();
    let status = snapshot.basic_status().unwrap();

    assert_eq!(status.phase, ResourcePhase::Failed);
    assert_eq!(status.observed_generation, Some(1));
    BaseResourceServiceHarness::assert_reconciliation_error(&status, Some("internal-error"));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_transient_failure_is_retried_by_the_startup_scan() {
    let harness = ResourceServiceLayerTestHarness::dispatching_with_fake_time(
        TestResourceReconcilerProvider::FailingReconcileOnce,
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.settle().await;
    assert_eq!(
        harness.load(&id).await.status().phase,
        ResourcePhase::Failed
    );

    harness.run_startup_scan().await;

    let resource = harness.load(&id).await;
    assert_eq!(resource.status().phase, ResourcePhase::Ready);
    BaseResourceServiceHarness::assert_reconciliation_error(resource.status(), None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_controller_reconciles_once_despite_its_own_status_messages() {
    let counter = Arc::new(AtomicU32::new(0));
    let harness = ResourceServiceLayerTestHarness::dispatching(
        TestResourceReconcilerProvider::Counting(counter.clone()),
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    // `Applied`, then `StatusUpdated` for the start and for the outcome
    harness.settle().await;

    assert_eq!(harness.load(&id).await.status().phase, ResourcePhase::Ready);
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_non_transient_failure_is_not_retried() {
    let harness = ResourceServiceLayerTestHarness::dispatching_with_fake_time(
        TestResourceReconcilerProvider::Rejecting,
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.settle().await;
    let status_generation = harness.load(&id).await.headers().status_generation;

    // Its own status messages do not retry it; only a new spec or the next
    // start does
    harness.settle().await;

    let resource = harness.load(&id).await;
    assert_eq!(resource.status().phase, ResourcePhase::Failed);
    assert_eq!(resource.headers().status_generation, status_generation);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Tests: reconciler invocation count
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_already_reconciled_is_no_op_and_reconciler_is_not_called() {
    // Already reconciled at the current generation, so needs_reconciliation()
    // is false and process() returns without invoking the reconciler
    let counter = Arc::new(AtomicU32::new(0));
    let harness = ResourceServiceLayerTestHarness::dispatching(
        TestResourceReconcilerProvider::Counting(counter.clone()),
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    // First process: Pending → reconciler called once → Ready
    harness.process(&id).await.unwrap();

    assert_eq!(
        counter.load(Ordering::SeqCst),
        1,
        "reconciler must be called on first reconcile"
    );

    // Second process: already Ready, so the reconciler is not called
    harness.process(&id).await.unwrap();

    assert_eq!(
        counter.load(Ordering::SeqCst),
        1,
        "reconciler must NOT be called again when resource is already reconciled"
    );

    // State must be unchanged after the no-op
    let snapshot = harness.get_snapshot_by_id(&id).await.unwrap();
    let status = snapshot.basic_status().unwrap();

    assert_eq!(status.phase, ResourcePhase::Ready);
    assert_eq!(snapshot.headers.generation, 1);
    assert_eq!(status.observed_generation, Some(1));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Tests: outbox messages
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reconcile_success_posts_status_updates_to_ready() {
    let mut mock_outbox = MockOutbox::new();
    BaseResourceServiceHarness::expect_applied_messages(&mut mock_outbox, 1, None);
    BaseResourceServiceHarness::expect_status_updated_message(
        &mut mock_outbox,
        ResourcePhase::Reconciling,
    );
    BaseResourceServiceHarness::expect_status_updated_message(
        &mut mock_outbox,
        ResourcePhase::Ready,
    );

    let harness = ResourceServiceLayerTestHarness::new_with_mock_outbox_and_reconciler(
        mock_outbox,
        TestResourceReconcilerProvider::Stub,
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.process(&id).await.unwrap();
    // MockOutbox verifies expected call counts on drop
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_non_transient_failure_posts_status_updates_to_failed() {
    let mut mock_outbox = MockOutbox::new();
    BaseResourceServiceHarness::expect_applied_messages(&mut mock_outbox, 1, None);
    BaseResourceServiceHarness::expect_status_updated_message(
        &mut mock_outbox,
        ResourcePhase::Reconciling,
    );
    BaseResourceServiceHarness::expect_status_updated_message(
        &mut mock_outbox,
        ResourcePhase::Failed,
    );

    let harness = ResourceServiceLayerTestHarness::new_with_mock_outbox_and_reconciler(
        mock_outbox,
        TestResourceReconcilerProvider::Rejecting,
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.process(&id).await.unwrap();
    // MockOutbox verifies expected call counts on drop
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Tests: concurrent modification
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_superseded_reconciliation_is_redone_for_the_new_generation() {
    // A concurrent apply during the reconciliation bumps the generation. The
    // outcome computed for the old generation is dropped, and the same call
    // reconciles the new one.
    let harness = ResourceServiceLayerTestHarness::dispatching(
        TestResourceReconcilerProvider::ConcurrentWrite(TestConcurrentWrite::UpdateSpec {
            value: "updated-concurrently",
        }),
    );
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");

    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.process(&id).await.unwrap();

    let snapshot = harness.get_snapshot_by_id(&id).await.unwrap();
    let status = snapshot.basic_status().unwrap();
    assert_eq!(snapshot.headers.generation, 2);
    assert_eq!(status.phase, ResourcePhase::Ready);
    assert_eq!(status.reconciled_generation, Some(2));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_status_write_during_reconciliation_does_not_strand_it() {
    // Another writer updates a condition during the reconciliation, so its
    // outcome is not recorded. The controller ignores status messages, so the
    // same call reconciles again on the current state.
    let harness = ResourceServiceLayerTestHarness::dispatching(
        TestResourceReconcilerProvider::ConcurrentWrite(TestConcurrentWrite::UpdateConditions),
    );
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");

    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.process(&id).await.unwrap();

    let resource = harness.load(&id).await;
    assert_eq!(resource.status().phase, ResourcePhase::Ready);
    assert!(
        resource
            .status()
            .conditions
            .get::<TestPayloadCondition>()
            .is_some(),
        "the other writer's condition is kept"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reconciler_write_rolls_back_when_outcome_is_not_recorded() {
    // The reconciler's own write commits only together with the outcome:
    // here it updates the status, so recording the outcome fails and the
    // transaction discards both. It does so on every attempt, so `process`
    // gives up with an error, for the next start to retry
    let harness = ResourceServiceLayerTestHarness::dispatching_transactional(
        TestResourceReconcilerProvider::InterferingReconcile { then_fails: false },
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    let result = harness.process(&id).await;
    assert_matches!(result, Err(_), "expected an error, got: {result:?}");

    // The status is as the start of the reconciliation left it: the
    // reconciler's writes are gone with the outcomes
    let snapshot = harness.get_snapshot_by_id(&id).await.unwrap();
    assert_eq!(snapshot.headers.status_generation, 2);
    assert_eq!(
        snapshot.basic_status().unwrap().phase,
        ResourcePhase::Reconciling
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_failed_reconcile_is_recorded_after_its_writes_roll_back() {
    // A database may refuse every further statement of a transaction in which
    // one failed, so the failure is recorded in a transaction of its own, after
    // the reconciler's writes are discarded
    let harness = ResourceServiceLayerTestHarness::dispatching_transactional(
        TestResourceReconcilerProvider::InterferingReconcile { then_fails: true },
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.process(&id).await.unwrap();

    let snapshot = harness.get_snapshot_by_id(&id).await.unwrap();
    let status = snapshot.basic_status().unwrap();
    assert_eq!(status.phase, ResourcePhase::Failed);
    assert_eq!(
        snapshot.headers.status_generation, 3,
        "one status update when reconciliation starts, one with its failure"
    );
    BaseResourceServiceHarness::assert_reconciliation_error(
        &status,
        Some(TEST_RECONCILIATION_ERROR_CODE_REJECTED),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_overlapping_reconciliations_of_one_generation_record_one_outcome() {
    // A second reconciliation runs to its end within the first one. It finds
    // the resource `Reconciling` already, so its start writes no status, and
    // records its outcome; the first one then finds the status changed and
    // records nothing.
    let harness = ResourceServiceLayerTestHarness::dispatching(
        TestResourceReconcilerProvider::ConcurrentWrite(TestConcurrentWrite::ReconcileAgain),
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.process(&id).await.unwrap();

    let resource = harness.load(&id).await;
    assert_eq!(resource.status().phase, ResourcePhase::Ready);
    assert_eq!(resource.headers().status_generation, 3);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Tests: deletion interaction
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_process_of_resource_being_deleted_completes_its_deletion_without_reconciling() {
    let counter = Arc::new(AtomicU32::new(0));
    let harness = ResourceServiceLayerTestHarness::dispatching(
        TestResourceReconcilerProvider::Counting(counter.clone()),
    );

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");
    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness
        .request_resources_deletion(account_handle.did, vec![id])
        .await;

    harness.process(&id).await.unwrap();

    let resource = harness.load(&id).await;
    assert_eq!(resource.status().phase, ResourcePhase::Deleted);
    assert_eq!(counter.load(Ordering::SeqCst), 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_deletion_requested_during_reconciliation_is_completed_instead() {
    let harness = ResourceServiceLayerTestHarness::dispatching(
        TestResourceReconcilerProvider::ConcurrentWrite(TestConcurrentWrite::RequestDeletion),
    );
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");

    let id = harness.apply_and_get_id(&account_handle, "res-a").await;

    harness.process(&id).await.unwrap();

    // The same call completes the deletion instead
    let resource = harness.load(&id).await;
    assert!(resource.headers().deletion_requested_at.is_some());
    assert_eq!(resource.status().phase, ResourcePhase::Deleted);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
