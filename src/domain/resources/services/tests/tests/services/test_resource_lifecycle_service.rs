// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use database_common::testing::{in_committed_transaction, in_rolled_back_transaction};
use dill::Catalog;
use event_sourcing::{AggregateAccess, EventStore};
use internal_error::InternalError;
use kamu_resources::{
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourceUseCaseError,
    DeclarativeResource,
    DeclarativeResourceState,
    EventSourcedResource,
    ManagedResource,
    RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE,
    RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI,
    RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE,
    RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI,
    RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI,
    ResourceBatchTransition,
    ResourceCleanupError,
    ResourceCleanupFailure,
    ResourceConditionPatchError,
    ResourceConditionUpdateError,
    ResourceConditionsPatch,
    ResourceDeletionCompletion,
    ResourceExtensionKind,
    ResourceExtensionResolutionError,
    ResourceID,
    ResourceLifecycleMessage,
    ResourceLifecycleMessageConditionChange,
    ResourceLifecycleMessageStatusUpdated,
    ResourceLifecycleService,
    ResourceLifecycleTransitionError,
    ResourcePhase,
    ResourceRawEventStore,
    ResourceRepository,
    ResourceSchemaProvider,
    ResourceSnapshotUpdate,
    ResourceTransitionSkip,
    ResourceTransitionSkipReason,
    ResourceVersion,
    TypeRef,
    TypeUri,
};
use kamu_resources_services::RESOURCE_STATUS_EVENT_MAX_SIZE;
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    BaseResourceServiceHarnessOpts,
    LabelUri,
    OtherTypeConditionUri,
    ResourcePersistenceService,
    TEST_OTHER_TYPE_CONDITION_URI,
    TEST_PAYLOAD_CONDITION_URI,
    TEST_STAGE_CONDITION_URI,
    TEST_UNKNOWN_CONDITION_URI,
    TestConditionAt,
    TestPayloadCondition,
    TestResource,
    TestResourceReconcileError,
    TestResourceSpec,
    TestResourceState,
    TestStageCondition,
    UnknownConditionUri,
};
use messaging_outbox::OutboxProvider;
use odf::metadata::resources::ResourceConditionType;

use crate::tests::utils::{ResourceServiceLayerTestHarness, ResourceServiceLayerTestHarnessOpts};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_begin_reconciliation_marks_reconciling_and_posts_status() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let mark = harness.message_count().await;

    let version = harness.version(&id).await;
    let started = harness
        .commit(|p| async move {
            p.begin_reconciliation(&id, Some(version.status_generation))
                .await
        })
        .await
        .unwrap();

    assert!(started.is_some());
    pretty_assertions::assert_eq!(harness.phase(&id).await, ResourcePhase::Reconciling);
    pretty_assertions::assert_eq!(
        harness.message_kinds_since(mark).await,
        ["StatusUpdated(Reconciling)"]
    );
}

#[test_log::test(tokio::test)]
async fn test_begin_reconciliation_of_reconciled_resource_changes_nothing() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply_and_begin("res-a").await;
    let version = harness.version(&id).await;
    harness
        .commit(|p| async move { p.complete_reconciliation(&id, version).await })
        .await
        .unwrap();
    let ready = harness.version(&id).await;

    // A stale expectation does not matter when there is nothing to start
    let stale = ready.status_generation + 1;
    let started = harness
        .commit(|p| async move { p.begin_reconciliation(&id, Some(stale)).await })
        .await
        .unwrap();

    assert!(started.is_none());
    pretty_assertions::assert_eq!(harness.version(&id).await, ready);
    pretty_assertions::assert_eq!(harness.phase(&id).await, ResourcePhase::Ready);
}

#[test_log::test(tokio::test)]
async fn test_begin_reconciliation_of_reconciling_resource_posts_nothing() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply_and_begin("res-a").await;
    let reconciling = harness.version(&id).await;
    let mark = harness.message_count().await;

    let started = harness
        .commit(|p| async move {
            p.begin_reconciliation(&id, Some(reconciling.status_generation))
                .await
        })
        .await
        .unwrap();

    assert!(started.is_some());
    pretty_assertions::assert_eq!(harness.version(&id).await, reconciling);
    pretty_assertions::assert_eq!(harness.message_kinds_since(mark).await, [] as [&str; 0]);
}

#[test_log::test(tokio::test)]
async fn test_begin_reconciliation_rejects_stale_status_generation() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;

    let stale = harness.version(&id).await.status_generation + 1;
    let result = harness
        .commit(|p| async move { p.begin_reconciliation(&id, Some(stale)).await })
        .await;

    assert_matches!(
        result,
        Err(ResourceLifecycleTransitionError::ConcurrentModification(_))
    );
    pretty_assertions::assert_eq!(harness.phase(&id).await, ResourcePhase::Pending);
}

#[test_log::test(tokio::test)]
async fn test_complete_reconciliation_marks_ready_and_posts_status() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply_and_begin("res-a").await;
    let mark = harness.message_count().await;

    let version = harness.version(&id).await;
    harness
        .commit(|p| async move { p.complete_reconciliation(&id, version).await })
        .await
        .unwrap();

    pretty_assertions::assert_eq!(harness.phase(&id).await, ResourcePhase::Ready);
    pretty_assertions::assert_eq!(
        harness.message_kinds_since(mark).await,
        ["StatusUpdated(Ready)"]
    );
}

#[test_log::test(tokio::test)]
async fn test_fail_reconciliation_marks_failed_and_posts_status() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply_and_begin("res-a").await;
    let mark = harness.message_count().await;

    let version = harness.version(&id).await;
    harness
        .commit(|p| async move {
            p.fail_reconciliation(&id, version, &reconcile_error())
                .await
        })
        .await
        .unwrap();

    pretty_assertions::assert_eq!(harness.phase(&id).await, ResourcePhase::Failed);
    pretty_assertions::assert_eq!(
        harness.message_kinds_since(mark).await,
        ["StatusUpdated(Failed)"]
    );
    pretty_assertions::assert_eq!(
        harness.raw_messages_since(mark).await[0]["StatusUpdated"]["changed_conditions"],
        serde_json::json!({
            RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI: {
                "Set": { "value": { "code": "internal-error", "message": "Internal error: Internal error" } }
            },
        })
    );
}

#[test_log::test(tokio::test)]
async fn test_reconciliation_outcome_rejects_stale_expectations() {
    for (outcome, staleness) in [
        (Outcome::Succeeded, Staleness::Generation),
        (Outcome::Succeeded, Staleness::StatusGeneration),
        (Outcome::Succeeded, Staleness::DeletionRequested),
        (Outcome::Failed, Staleness::Generation),
        (Outcome::Failed, Staleness::StatusGeneration),
        (Outcome::Failed, Staleness::DeletionRequested),
    ] {
        let harness = LifecycleServiceHarness::new().await;
        let id = harness.apply_and_begin("res-a").await;
        let version = harness.version(&id).await;
        harness.make_stale(&id, staleness).await;
        let mark = harness.message_count().await;

        let result = harness
            .commit(|p| async move {
                match outcome {
                    Outcome::Succeeded => p.complete_reconciliation(&id, version).await,
                    Outcome::Failed => {
                        p.fail_reconciliation(&id, version, &reconcile_error())
                            .await
                    }
                }
            })
            .await;

        assert_matches!(
            result,
            Err(ResourceLifecycleTransitionError::ConcurrentModification(_)),
            "{outcome:?}/{staleness:?}"
        );
        pretty_assertions::assert_eq!(
            harness.message_kinds_since(mark).await,
            [] as [&str; 0],
            "{outcome:?}/{staleness:?}"
        );
    }
}

#[test_log::test(tokio::test)]
async fn test_request_deletion_posts_one_message_for_the_batch() {
    let harness = LifecycleServiceHarness::new().await;
    let ids = [harness.apply("res-a").await, harness.apply("res-b").await];
    let mark = harness.message_count().await;

    harness
        .commit(|p| async move { p.request_deletion(&ids).await })
        .await
        .unwrap();

    for id in &ids {
        pretty_assertions::assert_eq!(harness.phase(id).await, ResourcePhase::Deleting);
    }
    pretty_assertions::assert_eq!(
        harness.message_kinds_since(mark).await,
        ["DeletionRequested(2)"]
    );
}

#[test_log::test(tokio::test)]
async fn test_complete_deletion_skips_resources_not_awaiting_cleanup() {
    let harness = LifecycleServiceHarness::new().await;
    let deleting = harness.apply_and_request_deletion("res-a").await;
    let live = harness.apply("res-b").await;
    let mark = harness.message_count().await;

    let transition = harness
        .commit(|p| async move {
            p.complete_deletion(&[completion(deleting, None), completion(live, None)])
                .await
        })
        .await
        .unwrap();

    pretty_assertions::assert_eq!(transitioned_ids(&transition), [deleting]);
    pretty_assertions::assert_eq!(
        transition.skipped,
        [ResourceTransitionSkip {
            id: live,
            reason: ResourceTransitionSkipReason::NotAwaitingCleanup,
        }]
    );
    pretty_assertions::assert_eq!(harness.message_kinds_since(mark).await, ["Deleted(1)"]);
}

#[test_log::test(tokio::test)]
async fn test_complete_deletion_with_stale_status_generation_is_skipped() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply_and_request_deletion("res-a").await;
    let stale = harness.version(&id).await.status_generation + 1;
    let mark = harness.message_count().await;

    let transition = harness
        .commit(|p| async move { p.complete_deletion(&[completion(id, Some(stale))]).await })
        .await
        .unwrap();

    assert_matches!(
        transition.skipped.as_slice(),
        [ResourceTransitionSkip {
            reason: ResourceTransitionSkipReason::StatusConflict(_),
            ..
        }]
    );
    pretty_assertions::assert_eq!(harness.phase(&id).await, ResourcePhase::Deleting);
    pretty_assertions::assert_eq!(harness.message_kinds_since(mark).await, [] as [&str; 0]);
}

#[test_log::test(tokio::test)]
async fn test_record_cleanup_failure_keeps_deletion_in_progress() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply_and_request_deletion("res-a").await;
    let status_generation = harness.version(&id).await.status_generation;
    let mark = harness.message_count().await;

    let transition = harness
        .commit(|p| async move {
            p.record_cleanup_failure(&[cleanup_failure(id, status_generation)])
                .await
        })
        .await
        .unwrap();

    pretty_assertions::assert_eq!(transitioned_ids(&transition), [id]);
    harness.assert_cleanup_failed(&id).await;
    pretty_assertions::assert_eq!(
        harness.message_kinds_since(mark).await,
        ["StatusUpdated(Deleting)"]
    );
}

#[test_log::test(tokio::test)]
async fn test_record_cleanup_failure_with_stale_status_generation_is_skipped() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply_and_request_deletion("res-a").await;
    let stale = harness.version(&id).await.status_generation + 1;

    let transition = harness
        .commit(|p| async move {
            p.record_cleanup_failure(&[cleanup_failure(id, stale)])
                .await
        })
        .await
        .unwrap();

    assert_matches!(
        transition.skipped.as_slice(),
        [ResourceTransitionSkip {
            reason: ResourceTransitionSkipReason::StatusConflict(_),
            ..
        }]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_writers_patching_different_conditions_keep_both() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let read_by_both = harness.version(&id).await.status_generation;

    let first = harness
        .update_conditions(id, read_by_both, TestStageCondition::patch("running"))
        .await
        .unwrap();
    let after_first = first.headers().status_generation;
    harness
        .update_conditions(
            id,
            after_first,
            payload_patch(serde_json::json!({ "step": 1 })),
        )
        .await
        .unwrap();

    pretty_assertions::assert_eq!(after_first, read_by_both + 1);
    pretty_assertions::assert_eq!(
        harness.conditions(&id).await,
        [
            (
                condition_key(TEST_STAGE_CONDITION_URI),
                serde_json::json!("running")
            ),
            (
                condition_key(TEST_PAYLOAD_CONDITION_URI),
                serde_json::json!({ "step": 1 })
            ),
            (
                condition_key(RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI),
                serde_json::to_value(BaseResourceServiceHarness::make_provenance()).unwrap()
            ),
        ]
        .into()
    );
}

#[test_log::test(tokio::test)]
async fn test_writer_with_stale_status_generation_changes_nothing() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let read_by_both = harness.version(&id).await.status_generation;
    harness
        .update_conditions(id, read_by_both, TestStageCondition::patch("running"))
        .await
        .unwrap();
    let version = harness.version(&id).await;
    let mark = harness.message_count().await;

    let result = harness
        .update_conditions(
            id,
            read_by_both,
            payload_patch(serde_json::json!({ "step": 1 })),
        )
        .await;

    assert_matches!(
        result,
        Err(ResourceConditionUpdateError::ConcurrentModification(_))
    );
    pretty_assertions::assert_eq!(harness.version(&id).await, version);
    pretty_assertions::assert_eq!(harness.message_kinds_since(mark).await, [] as [&str; 0]);
}

#[test_log::test(tokio::test)]
async fn test_invalid_condition_patch_changes_nothing() {
    let cases = [
        (
            ResourceConditionsPatch::new().set(TestConditionAt::<UnknownConditionUri>::default()),
            ResourceConditionPatchError::Resolution(ResourceExtensionResolutionError::UnknownUri {
                kind: ResourceExtensionKind::Condition,
                uri: uri(TEST_UNKNOWN_CONDITION_URI),
            }),
        ),
        (
            ResourceConditionsPatch::new().set(TestConditionAt::<OtherTypeConditionUri>::default()),
            ResourceConditionPatchError::Resolution(
                ResourceExtensionResolutionError::Inapplicable {
                    uri: uri(TEST_OTHER_TYPE_CONDITION_URI),
                    resource_schema: uri(TestResource::SCHEMA_STR),
                },
            ),
        ),
        (
            ResourceConditionsPatch::new().set(TestConditionAt::<LabelUri>::default()),
            ResourceConditionPatchError::Resolution(
                ResourceExtensionResolutionError::KindMismatch {
                    uri: uri(RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI),
                    expected_kind: ResourceExtensionKind::Condition,
                    actual_kind: ResourceExtensionKind::Label,
                },
            ),
        ),
        (
            ResourceConditionsPatch::new()
                .remove(uri(RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI)),
            ResourceConditionPatchError::FrameworkOwned {
                key: uri(RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI),
            },
        ),
        (
            ResourceConditionsPatch::new().set(BaseResourceServiceHarness::make_provenance()),
            ResourceConditionPatchError::FrameworkOwned {
                key: uri(RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI),
            },
        ),
        (
            ResourceConditionsPatch::new()
                .remove(uri(RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI)),
            ResourceConditionPatchError::FrameworkOwned {
                key: uri(RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI),
            },
        ),
    ];

    for (patch, expected) in cases {
        let harness = LifecycleServiceHarness::new().await;
        let id = harness.apply("res-a").await;
        let version = harness.version(&id).await;
        let events = harness.event_count().await;
        let messages = harness.message_count().await;

        let result = harness
            .update_conditions(id, version.status_generation, patch)
            .await;

        let Err(ResourceConditionUpdateError::InvalidPatch(error)) = result else {
            panic!("expected {expected:?}, got {result:?}");
        };
        pretty_assertions::assert_eq!(error, expected);
        pretty_assertions::assert_eq!(harness.version(&id).await, version, "{expected:?}");
        pretty_assertions::assert_eq!(harness.event_count().await, events, "{expected:?}");
        pretty_assertions::assert_eq!(harness.message_count().await, messages, "{expected:?}");
    }
}

#[test_log::test(tokio::test)]
async fn test_status_write_over_the_event_size_limit_changes_nothing() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let version = harness.version(&id).await;
    let events = harness.event_count().await;
    let messages = harness.message_count().await;

    let result = harness
        .update_conditions(
            id,
            version.status_generation,
            payload_patch(
                serde_json::json!({ "data": "x".repeat(RESOURCE_STATUS_EVENT_MAX_SIZE) }),
            ),
        )
        .await;

    assert_matches!(
        &result,
        Err(ResourceConditionUpdateError::Internal(err))
            if std::error::Error::source(err)
                .is_some_and(|source| source.to_string().contains("more than the limit"))
    );
    pretty_assertions::assert_eq!(harness.version(&id).await, version);
    pretty_assertions::assert_eq!(harness.event_count().await, events);
    pretty_assertions::assert_eq!(harness.message_count().await, messages);
}

#[test_log::test(tokio::test)]
async fn test_status_write_under_the_event_size_limit_is_recorded() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let version = harness.version(&id).await;

    let result = harness
        .update_conditions(
            id,
            version.status_generation,
            payload_patch(
                serde_json::json!({ "data": "x".repeat(RESOURCE_STATUS_EVENT_MAX_SIZE - 4096) }),
            ),
        )
        .await;

    assert_matches!(result, Ok(_));
}

#[test_log::test(tokio::test)]
async fn test_spec_over_the_status_event_size_limit_is_saved() {
    // The limit bounds status events only
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let version = harness.version(&id).await;

    harness
        .update_spec(
            &harness.account,
            id,
            "res-a",
            &"x".repeat(RESOURCE_STATUS_EVENT_MAX_SIZE + 1),
        )
        .await;

    assert!(harness.version(&id).await.generation > version.generation);
}

#[test_log::test(tokio::test)]
async fn test_condition_over_its_size_limit_changes_nothing() {
    let cases = [
        (
            payload_patch(
                serde_json::json!({ "data": "x".repeat(2 * RESOURCE_STATUS_EVENT_MAX_SIZE) }),
            ),
            TEST_PAYLOAD_CONDITION_URI,
            2 * RESOURCE_STATUS_EVENT_MAX_SIZE,
        ),
        (
            TestStageCondition::patch(&"x".repeat(RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE)),
            TEST_STAGE_CONDITION_URI,
            RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE,
        ),
    ];

    for (patch, key, limit) in cases {
        let harness = LifecycleServiceHarness::new().await;
        let id = harness.apply("res-a").await;
        let version = harness.version(&id).await;
        let events = harness.event_count().await;
        let messages = harness.message_count().await;

        let result = harness
            .update_conditions(id, version.status_generation, patch)
            .await;

        assert_matches!(
            &result,
            Err(ResourceConditionUpdateError::InvalidPatch(ResourceConditionPatchError::TooLarge(
                error
            ))) if error.key == uri(key) && error.limit == limit && error.size > limit,
            "{key}"
        );
        pretty_assertions::assert_eq!(harness.version(&id).await, version, "{key}");
        pretty_assertions::assert_eq!(harness.event_count().await, events, "{key}");
        pretty_assertions::assert_eq!(harness.message_count().await, messages, "{key}");
    }
}

#[test_log::test(tokio::test)]
async fn test_condition_at_its_size_limit_is_recorded() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let version = harness.version(&id).await;
    // A string condition: its value and two quotes
    let stage = "x".repeat(RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE - 2);

    let result = harness
        .update_conditions(
            id,
            version.status_generation,
            TestStageCondition::patch(&stage),
        )
        .await;

    assert_matches!(result, Ok(_));
}

#[test_log::test(tokio::test)]
async fn test_initial_condition_over_its_size_limit_fails_the_apply() {
    let harness = LifecycleServiceHarness::new().await;
    let events = harness.event_count().await;

    let result = harness
        .apply_with_value(
            "res-a",
            &format!(
                "staged:{}",
                "x".repeat(RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE)
            ),
        )
        .await;

    assert_matches!(
        &result,
        Err(ApplyResourceUseCaseError::Internal(err))
            if std::error::Error::source(err)
                .is_some_and(|source| source.to_string().contains("more than its limit"))
    );
    pretty_assertions::assert_eq!(harness.event_count().await, events);
}

#[test_log::test(tokio::test)]
async fn test_stored_condition_over_its_size_limit_still_loads_and_takes_patches() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let stage = "x".repeat(RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE);
    harness
        .write_condition_unchecked(&id, TestStageCondition::new(&stage))
        .await;
    let version = harness.version(&id).await;

    let result = harness
        .update_conditions(
            id,
            version.status_generation,
            payload_patch(serde_json::json!({ "data": "small" })),
        )
        .await;

    assert_matches!(result, Ok(_));
    pretty_assertions::assert_eq!(
        harness.conditions(&id).await[&condition_key(TEST_STAGE_CONDITION_URI)],
        serde_json::json!(stage)
    );
}

#[test_log::test(tokio::test)]
async fn test_long_failure_message_is_truncated_to_fit() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply_and_begin("res-a").await;
    let version = harness.version(&id).await;
    let error = TestResourceReconcileError::Rejected(
        "x".repeat(2 * RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE),
    );

    harness
        .commit(|p| async move { p.fail_reconciliation(&id, version, &error).await })
        .await
        .unwrap();
    harness.assert_truncated_reconciliation_error(&id).await;
}

#[test_log::test(tokio::test)]
async fn test_change_rejected_by_status_rules_changes_nothing() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let status_generation = harness.version(&id).await.status_generation;
    harness
        .update_conditions(
            id,
            status_generation,
            TestStageCondition::patch(TestResource::FINAL_STAGE),
        )
        .await
        .unwrap();
    let version = harness.version(&id).await;
    let events = harness.event_count().await;
    let messages = harness.message_count().await;

    for patch in [
        TestStageCondition::patch("running"),
        ResourceConditionsPatch::new().remove(uri(TEST_STAGE_CONDITION_URI)),
    ] {
        let result = harness
            .update_conditions(id, version.status_generation, patch)
            .await;

        assert_matches!(result, Err(ResourceConditionUpdateError::Rejected(_)));
    }
    pretty_assertions::assert_eq!(harness.version(&id).await, version);
    pretty_assertions::assert_eq!(harness.event_count().await, events);
    pretty_assertions::assert_eq!(harness.message_count().await, messages);
}

#[test_log::test(tokio::test)]
async fn test_status_updated_message_carries_values_of_carried_conditions_only() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let status_generation = harness.version(&id).await.status_generation;
    let mark = harness.message_count().await;

    let updated = harness
        .update_conditions(
            id,
            status_generation,
            TestStageCondition::patch("running")
                .set(TestPayloadCondition::new(serde_json::json!({ "step": 1 }))),
        )
        .await
        .unwrap();

    let [message] = harness.status_updates_since(mark).await.try_into().unwrap();
    pretty_assertions::assert_eq!(message.resource.id, id);
    pretty_assertions::assert_eq!(message.resource.schema, uri(TestResource::SCHEMA_STR));
    pretty_assertions::assert_eq!(message.resource.headers, *updated.headers());
    pretty_assertions::assert_eq!(
        harness.raw_messages_since(mark).await[0]["StatusUpdated"]["changed_conditions"],
        serde_json::json!({
            TEST_PAYLOAD_CONDITION_URI: "SetEmpty",
            TEST_STAGE_CONDITION_URI: { "Set": { "value": "running" } },
        })
    );
}

#[test_log::test(tokio::test)]
async fn test_status_updated_message_names_only_conditions_that_changed() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let status_generation = harness.version(&id).await.status_generation;
    let staged = harness
        .update_conditions(
            id,
            status_generation,
            TestStageCondition::patch("running")
                .set(TestPayloadCondition::new(serde_json::json!({ "step": 1 }))),
        )
        .await
        .unwrap();
    let mark = harness.message_count().await;

    harness
        .update_conditions(
            id,
            staged.headers().status_generation,
            TestStageCondition::patch("running").remove(uri(TEST_PAYLOAD_CONDITION_URI)),
        )
        .await
        .unwrap();

    let [message] = harness.status_updates_since(mark).await.try_into().unwrap();
    pretty_assertions::assert_eq!(
        message.changed_conditions,
        [(
            uri(TEST_PAYLOAD_CONDITION_URI),
            ResourceLifecycleMessageConditionChange::Removed
        )]
        .into()
    );
}

#[test_log::test(tokio::test)]
async fn test_patch_that_changes_nothing_records_nothing() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply("res-a").await;
    let status_generation = harness.version(&id).await.status_generation;
    harness
        .update_conditions(id, status_generation, TestStageCondition::patch("running"))
        .await
        .unwrap();
    let version = harness.version(&id).await;
    let events = harness.event_count().await;
    let messages = harness.message_count().await;

    harness
        .update_conditions(
            id,
            version.status_generation,
            TestStageCondition::patch("running").remove(uri(TEST_PAYLOAD_CONDITION_URI)),
        )
        .await
        .unwrap();

    pretty_assertions::assert_eq!(harness.version(&id).await, version);
    pretty_assertions::assert_eq!(harness.event_count().await, events);
    pretty_assertions::assert_eq!(harness.message_count().await, messages);
}

#[test_log::test(tokio::test)]
async fn test_conditions_are_patched_while_deleting_but_not_once_deleted() {
    let harness = LifecycleServiceHarness::new().await;
    let id = harness.apply_and_request_deletion("res-a").await;
    let status_generation = harness.version(&id).await.status_generation;
    let mark = harness.message_count().await;

    let deleting = harness
        .update_conditions(
            id,
            status_generation,
            TestStageCondition::patch(TestResource::FINAL_STAGE),
        )
        .await
        .unwrap();
    pretty_assertions::assert_eq!(deleting.status().phase, ResourcePhase::Deleting);
    pretty_assertions::assert_eq!(
        harness.message_kinds_since(mark).await,
        ["StatusUpdated(Deleting)"]
    );

    harness
        .commit(|p| async move { p.complete_deletion(&[completion(id, None)]).await })
        .await
        .unwrap();
    let deleted = harness.version(&id).await;

    let result = harness
        .update_conditions(
            id,
            deleted.status_generation,
            payload_patch(serde_json::json!({ "step": 1 })),
        )
        .await;

    assert_matches!(result, Err(ResourceConditionUpdateError::Lifecycle(_)));
    pretty_assertions::assert_eq!(harness.version(&id).await, deleted);
}

#[test_log::test(tokio::test)]
async fn test_rolled_back_transition_leaves_no_event_and_no_message() {
    for transition in [
        Transition::BeginReconciliation,
        Transition::CompleteReconciliation,
        Transition::FailReconciliation,
        Transition::RequestDeletion,
        Transition::CompleteDeletion,
        Transition::RecordCleanupFailure,
        Transition::UpdateConditions,
    ] {
        let harness = LifecycleServiceHarness::new().await;
        let id = harness.prepare_for(transition).await;
        let version = harness.version(&id).await;
        let events = harness.event_count().await;
        let messages = harness.message_count().await;

        harness
            .roll_back(|p| async move { transition.apply(p.as_ref(), id, version).await })
            .await;

        pretty_assertions::assert_eq!(harness.version(&id).await, version, "{transition:?}");
        pretty_assertions::assert_eq!(harness.event_count().await, events, "{transition:?}");
        pretty_assertions::assert_eq!(harness.message_count().await, messages, "{transition:?}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy)]
enum Outcome {
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Copy)]
enum Staleness {
    Generation,
    StatusGeneration,
    DeletionRequested,
}

#[derive(Debug, Clone, Copy)]
enum Transition {
    BeginReconciliation,
    CompleteReconciliation,
    FailReconciliation,
    RequestDeletion,
    CompleteDeletion,
    RecordCleanupFailure,
    UpdateConditions,
}

impl Transition {
    /// Applies the transition and expects it to succeed
    async fn apply(
        self,
        lifecycle_service: &dyn ResourceLifecycleService<TestResource>,
        id: ResourceID,
        version: ResourceVersion,
    ) {
        match self {
            Self::BeginReconciliation => {
                lifecycle_service
                    .begin_reconciliation(&id, Some(version.status_generation))
                    .await
                    .unwrap();
            }
            Self::CompleteReconciliation => {
                lifecycle_service
                    .complete_reconciliation(&id, version)
                    .await
                    .unwrap();
            }
            Self::FailReconciliation => {
                lifecycle_service
                    .fail_reconciliation(&id, version, &reconcile_error())
                    .await
                    .unwrap();
            }
            Self::RequestDeletion => {
                lifecycle_service.request_deletion(&[id]).await.unwrap();
            }
            Self::CompleteDeletion => {
                let transition = lifecycle_service
                    .complete_deletion(&[completion(id, None)])
                    .await
                    .unwrap();
                pretty_assertions::assert_eq!(transitioned_ids(&transition), [id]);
            }
            Self::RecordCleanupFailure => {
                let transition = lifecycle_service
                    .record_cleanup_failure(&[cleanup_failure(id, version.status_generation)])
                    .await
                    .unwrap();
                pretty_assertions::assert_eq!(transitioned_ids(&transition), [id]);
            }
            Self::UpdateConditions => {
                lifecycle_service
                    .update_conditions(
                        &id,
                        version.status_generation,
                        &TestStageCondition::patch("running"),
                    )
                    .await
                    .unwrap();
            }
        }
    }
}

fn reconcile_error() -> TestResourceReconcileError {
    TestResourceReconcileError::Internal(InternalError::new("reconcile failed"))
}

fn completion(
    id: ResourceID,
    expected_status_generation: Option<u64>,
) -> ResourceDeletionCompletion {
    ResourceDeletionCompletion {
        id,
        expected_status_generation,
    }
}

fn cleanup_failure(id: ResourceID, expected_status_generation: u64) -> ResourceCleanupFailure {
    ResourceCleanupFailure {
        id,
        expected_status_generation,
        error: Arc::new(ResourceCleanupError::Internal(InternalError::new(
            "cleanup failed",
        ))),
    }
}

fn uri(uri: &str) -> TypeUri {
    TypeUri::new_unchecked(uri)
}

fn condition_key(uri: &str) -> TypeRef {
    TypeRef::Uri(TypeUri::new_unchecked(uri))
}

fn payload_patch(payload: serde_json::Value) -> ResourceConditionsPatch {
    ResourceConditionsPatch::new().set(TestPayloadCondition::new(payload))
}

fn transitioned_ids(transition: &ResourceBatchTransition<TestResourceState>) -> Vec<ResourceID> {
    transition
        .transitioned
        .iter()
        .map(|resource| *resource.id())
        .collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(ResourceServiceLayerTestHarness, base)]
struct LifecycleServiceHarness {
    base: ResourceServiceLayerTestHarness,
    account: odf::ResourceOwnerHandle,
}

impl LifecycleServiceHarness {
    async fn new() -> Self {
        let base =
            ResourceServiceLayerTestHarness::new_with_opts(ResourceServiceLayerTestHarnessOpts {
                base_opts: BaseResourceServiceHarnessOpts {
                    outbox_provider: OutboxProvider::Dispatching,
                    transactional: true,
                    ..Default::default()
                },
                ..Default::default()
            });
        let account = base.ensure_test_account("test-owner").await;

        Self { base, account }
    }

    /// Runs `f` with the lifecycle service of a transaction that commits
    async fn commit<F, Fut, T>(&self, f: F) -> T
    where
        F: FnOnce(Arc<dyn ResourceLifecycleService<TestResource>>) -> Fut,
        Fut: Future<Output = T>,
    {
        in_committed_transaction(self.catalog(), |catalog| async move {
            f(Self::lifecycle_service_in(&catalog)).await
        })
        .await
    }

    /// Runs `f` with the lifecycle service of a transaction that rolls back
    async fn roll_back<F, Fut>(&self, f: F)
    where
        F: FnOnce(Arc<dyn ResourceLifecycleService<TestResource>>) -> Fut,
        Fut: Future<Output = ()>,
    {
        in_rolled_back_transaction(self.catalog(), |catalog| async move {
            f(Self::lifecycle_service_in(&catalog)).await;
        })
        .await;
    }

    fn lifecycle_service_in(catalog: &Catalog) -> Arc<dyn ResourceLifecycleService<TestResource>> {
        catalog.get_one().unwrap()
    }

    async fn apply(&self, name: &str) -> ResourceID {
        self.apply_and_get_id(&self.account, name).await
    }

    async fn apply_and_begin(&self, name: &str) -> ResourceID {
        let id = self.apply(name).await;
        let status_generation = self.version(&id).await.status_generation;
        self.commit(|p| async move { p.begin_reconciliation(&id, Some(status_generation)).await })
            .await
            .unwrap();
        id
    }

    async fn apply_and_request_deletion(&self, name: &str) -> ResourceID {
        let id = self.apply(name).await;
        self.commit(|p| async move { p.request_deletion(&[id]).await })
            .await
            .unwrap();
        id
    }

    /// Brings the resource into the state the transition applies to
    async fn prepare_for(&self, transition: Transition) -> ResourceID {
        match transition {
            Transition::BeginReconciliation
            | Transition::RequestDeletion
            | Transition::UpdateConditions => self.apply("res-a").await,
            Transition::CompleteReconciliation | Transition::FailReconciliation => {
                self.apply_and_begin("res-a").await
            }
            Transition::CompleteDeletion | Transition::RecordCleanupFailure => {
                self.apply_and_request_deletion("res-a").await
            }
        }
    }

    /// Changes the resource after a reconciliation began, so its outcome no
    /// longer applies
    async fn make_stale(&self, id: &ResourceID, staleness: Staleness) {
        match staleness {
            Staleness::Generation => {
                let snapshot = self.get_snapshot_by_id(id).await.unwrap();
                self.apply_test_uc()
                    .apply(ApplyResourceParams {
                        id: Some(*id),
                        ..BaseResourceServiceHarness::make_apply_params(
                            self.account.clone(),
                            Some(snapshot.headers.name.as_str()),
                            TestResourceSpec {
                                value: "updated".to_string(),
                            },
                        )
                    })
                    .await
                    .unwrap()
                    .expect_applied();
            }
            Staleness::StatusGeneration => self.update_status_concurrently(id).await,
            Staleness::DeletionRequested => {
                let id = *id;
                self.commit(|p| async move { p.request_deletion(&[id]).await })
                    .await
                    .unwrap();
            }
        }
    }

    /// Another status writer updates the status of the resource
    async fn update_status_concurrently(&self, id: &ResourceID) {
        let mut resource = self.load(id).await;
        let mut new_status = resource.status().clone();
        new_status.observed_at = Some(self.time_source().now() + chrono::Duration::seconds(1));
        let status_generation = resource.headers().status_generation;
        resource
            .try_update_status(self.time_source().now(), status_generation, new_status)
            .unwrap();
        self.catalog()
            .get_one::<dyn ResourcePersistenceService<TestResource>>()
            .unwrap()
            .save(&mut resource)
            .await
            .unwrap();
    }

    async fn apply_with_value(
        &self,
        name: &str,
        value: &str,
    ) -> Result<
        ApplyResourceApplicationDecision<TestResource>,
        ApplyResourceUseCaseError<TestResource>,
    > {
        self.apply_test_uc()
            .apply(BaseResourceServiceHarness::make_apply_params(
                self.account.clone(),
                Some(name),
                TestResourceSpec {
                    value: value.to_string(),
                },
            ))
            .await
    }

    /// Sets a condition the way an older version of a schema allowed: the
    /// write skips the checks persistence makes
    async fn write_condition_unchecked(
        &self,
        id: &ResourceID,
        condition: impl ResourceConditionType,
    ) {
        let mut resource = self.load(id).await;
        let mut new_status = resource.status().clone();
        new_status.conditions.set(condition);
        let status_generation = resource.headers().status_generation;
        resource
            .try_update_status(self.time_source().now(), status_generation, new_status)
            .unwrap();

        let expected_last_event_id = resource.aggregate().last_stored_event_id();
        let event_store = self
            .catalog()
            .get_one::<dyn EventStore<TestResourceState>>()
            .unwrap();
        resource
            .aggregate_mut()
            .save(event_store.as_ref())
            .await
            .unwrap();
        self.catalog()
            .get_one::<dyn ResourceRepository>()
            .unwrap()
            .update_resources(&[ResourceSnapshotUpdate {
                snapshot: resource.make_resource_snapshot().unwrap(),
                expected_last_event_id,
            }])
            .await
            .unwrap();
    }

    async fn update_conditions(
        &self,
        id: ResourceID,
        expected_status_generation: u64,
        patch: ResourceConditionsPatch,
    ) -> Result<TestResourceState, ResourceConditionUpdateError<TestResource>> {
        self.commit(|p| async move {
            p.update_conditions(&id, expected_status_generation, &patch)
                .await
        })
        .await
    }

    async fn conditions(&self, id: &ResourceID) -> BTreeMap<TypeRef, serde_json::Value> {
        self.load(id)
            .await
            .status()
            .conditions
            .entries
            .iter()
            .map(|(key, value)| (key.clone(), value.to_json().unwrap()))
            .collect()
    }

    async fn version(&self, id: &ResourceID) -> ResourceVersion {
        let resource = self.load(id).await;
        ResourceVersion::from(resource.headers())
    }

    async fn phase(&self, id: &ResourceID) -> ResourcePhase {
        self.load(id).await.status().phase
    }

    async fn assert_cleanup_failed(&self, id: &ResourceID) {
        let resource = self.load(id).await;
        pretty_assertions::assert_eq!(resource.status().phase, ResourcePhase::Deleting);
        BaseResourceServiceHarness::assert_reconciliation_error(
            resource.status(),
            Some("cleanup-failed"),
        );
    }

    async fn assert_truncated_reconciliation_error(&self, id: &ResourceID) {
        let error = &self.conditions(id).await
            [&condition_key(RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI)];
        assert!(error.to_string().len() <= RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE);
        assert!(error["message"].as_str().unwrap().ends_with('…'), "{error}");
    }

    async fn event_count(&self) -> usize {
        self.catalog()
            .get_one::<dyn ResourceRawEventStore>()
            .unwrap()
            .total_events_stored()
            .await
            .unwrap()
    }

    async fn message_count(&self) -> usize {
        self.lifecycle_messages().await.len()
    }

    /// The kind of every lifecycle message posted after the first `mark`, with
    /// the resource count of batch messages
    async fn message_kinds_since(&self, mark: usize) -> Vec<String> {
        self.lifecycle_messages()
            .await
            .into_iter()
            .skip(mark)
            .map(|message| match message {
                ResourceLifecycleMessage::Applied(_) => "Applied".to_string(),
                ResourceLifecycleMessage::DeletionRequested(message) => {
                    format!("DeletionRequested({})", message.resources.len())
                }
                ResourceLifecycleMessage::Deleted(message) => {
                    format!("Deleted({})", message.resources.len())
                }
                ResourceLifecycleMessage::StatusUpdated(message) => {
                    format!("StatusUpdated({:?})", message.status.phase)
                }
                ResourceLifecycleMessage::Purged(message) => {
                    format!("Purged({})", message.ids.len())
                }
            })
            .collect()
    }

    async fn status_updates_since(
        &self,
        mark: usize,
    ) -> Vec<ResourceLifecycleMessageStatusUpdated> {
        self.lifecycle_messages()
            .await
            .into_iter()
            .skip(mark)
            .filter_map(|message| match message {
                ResourceLifecycleMessage::StatusUpdated(message) => Some(message),
                ResourceLifecycleMessage::Applied(_)
                | ResourceLifecycleMessage::DeletionRequested(_)
                | ResourceLifecycleMessage::Deleted(_)
                | ResourceLifecycleMessage::Purged(_) => None,
            })
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
