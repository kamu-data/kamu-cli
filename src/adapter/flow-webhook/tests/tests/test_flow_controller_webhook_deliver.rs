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

use chrono::Utc;
use internal_error::InternalError;
use kamu_accounts::{DEFAULT_ACCOUNT_NAME, TEST_ACCOUNT_ID};
use kamu_adapter_flow_dataset::{DATASET_RESOURCE_TYPE, FLOW_TYPE_DATASET_INGEST};
use kamu_adapter_flow_webhook::*;
use kamu_adapter_task_webhook::{
    LogicalPlanWebhookDeliver,
    TaskErrorWebhookDelivery,
    TaskSpecWebhookDelivery,
    WebhookDeliveryFailed,
    WebhookDeliveryFailureReason,
    WebhookDeliveryParams,
    WebhookDeliveryResultPayload,
    WebhookDeliveryTaskKind,
};
use kamu_datasets::{
    DatasetEntry,
    DatasetEntryService,
    DatasetIncrementQueryService,
    MockDatasetIncrementQueryService,
};
use kamu_datasets_services::testing::{FakeDatasetEntryService, FakeDatasetReferenceService};
use kamu_flow_system::*;
use kamu_flow_system_inmem::{InMemoryFlowEventStore, InMemoryFlowSystemEventBridge};
use kamu_task_system::{
    LogicalPlan,
    TaskError,
    TaskErrorPayload,
    TaskOutcome,
    TaskPayload,
    TaskResourceSpecInput,
    TaskResult,
    TaskSpecCommon,
    TypedTaskKind,
};
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;
use kamu_webhooks::{
    WebhookEventType,
    WebhookEventTypeCatalog,
    WebhookSendConnectionTimeoutError,
    WebhookSendFailedToConnectError,
    WebhookSubscription,
    WebhookSubscriptionEventStore,
    WebhookSubscriptionID,
    WebhookSubscriptionLabel,
    WebhookSubscriptionSecret,
    WebhookUnsuccessfulResponseError,
    WebhooksConfig,
};
use kamu_webhooks_inmem::InMemoryWebhookSubscriptionEventStore;
use kamu_webhooks_services::WebhookSubscriptionQueryServiceImpl;
use secrecy::SecretString;
use serde_json::json;
use time_source::SystemTimeSourceDefault;
use url::Url;
use uuid::Uuid;
use wakeup_listener::WakeupListenerMetrics;

use super::utils::{DatasetWebhookWatermarks, LinearDatasetHistory};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_register_sensor() {
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    let mut mock_flow_sensor_dispatcher = MockFlowSensorDispatcher::with_register_sensor_for_scope(
        FlowScopeSubscription::make_scope(subscription_id, &event_type, Some(&foo_dataset_id)),
    );
    mock_flow_sensor_dispatcher
        .expect_find_sensor()
        .times(1)
        .returning(|_| None);

    let harness = FlowControllerWebhookDeliverHarness::with_overrides(mock_flow_sensor_dispatcher);
    harness.register_dataset(&foo_dataset_id);

    let delivery_binding =
        webhook_deliver_binding(subscription_id, &event_type, Some(&foo_dataset_id));

    harness
        .controller
        .ensure_flow_sensor(
            &delivery_binding,
            FlowSensorActivation::CatchUp(Utc::now()),
            ReactiveRule::empty(),
        )
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan() {
    let head_1 = LinearDatasetHistory::head(1);

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_1);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    let delivery_flow = harness
        .make_delivery_flow_new_data(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            None,
            vec![&head_1],
        )
        .await;

    let logical_plan = harness.build_task_logical_plan(&delivery_flow).await;
    pretty_assertions::assert_eq!(
        logical_plan,
        LogicalPlan {
            plan_type: LogicalPlanWebhookDeliver::TYPE_ID.to_string(),
            payload: json!({
                "webhook_subscription_id": subscription_id.to_string(),
                "webhook_event_type": event_type.to_string(),
                "webhook_payload": {
                    "block_ref": "head",
                    "dataset_id": foo_dataset_id.to_string(),
                    "is_breaking_change": false,
                    "new_hash": head_1.to_string(),
                    "owner_account_id": TEST_ACCOUNT_ID.to_string(),
                    "version": 2,
                },
                "webhook_watermark": { "head": head_1.to_string() },
            }),
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_multiple_updates() {
    let [head_1, head_2, head_3] = [1, 2, 3].map(LinearDatasetHistory::head);

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_3);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    let delivery_flow = harness
        .make_delivery_flow_new_data(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            Some(&head_1),
            vec![&head_2, &head_3],
        )
        .await;

    pretty_assertions::assert_eq!(
        harness.build_webhook_payload(&delivery_flow).await,
        json!({
            "block_ref": "head",
            "dataset_id": foo_dataset_id.to_string(),
            "is_breaking_change": false,
            "new_hash": head_3.to_string(),
            "old_hash": head_1.to_string(),
            "owner_account_id": TEST_ACCOUNT_ID.to_string(),
            "version": 2,
        }),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_breaking() {
    let head_2 = LinearDatasetHistory::head(2);
    let diverged_head = LinearDatasetHistory::diverged_head();

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_2);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    let delivery_flow = harness
        .make_delivery_flow_breaking(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            Some(&diverged_head),
            &head_2,
        )
        .await;

    pretty_assertions::assert_eq!(
        harness.build_webhook_payload(&delivery_flow).await,
        json!({
            "block_ref": "head",
            "dataset_id": foo_dataset_id.to_string(),
            "is_breaking_change": true,
            "new_hash": head_2.to_string(),
            "old_hash": diverged_head.to_string(),
            "owner_account_id": TEST_ACCOUNT_ID.to_string(),
            "version": 2,
        }),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_covers_changes_since_delivered_head() {
    let [head_1, head_2, head_3] = [1, 2, 3].map(LinearDatasetHistory::head);

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_3);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    // The receiver has 1, the delivery of 1 -> 2 was lost, so the next one reports
    // 1 -> 3
    harness.set_delivered_head(subscription_id, &head_1).await;

    let delivery_flow = harness
        .make_delivery_flow_new_data(
            FlowID::new(100),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            Some(&head_2),
            vec![&head_3],
        )
        .await;

    pretty_assertions::assert_eq!(
        harness.build_webhook_payload(&delivery_flow).await,
        json!({
            "block_ref": "head",
            "dataset_id": foo_dataset_id.to_string(),
            "is_breaking_change": false,
            "new_hash": head_3.to_string(),
            "old_hash": head_1.to_string(),
            "owner_account_id": TEST_ACCOUNT_ID.to_string(),
            "version": 2,
        }),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_reports_current_head() {
    let [head_1, head_2, head_3] = [1, 2, 3].map(LinearDatasetHistory::head);

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_3);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();
    harness.set_delivered_head(subscription_id, &head_1).await;

    // Triggered by the update to 2, while the dataset has already moved to 3
    let delivery_flow = harness
        .make_delivery_flow_new_data(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            Some(&head_1),
            vec![&head_2],
        )
        .await;

    let logical_plan = harness.build_task_logical_plan(&delivery_flow).await;
    pretty_assertions::assert_eq!(
        logical_plan.payload["webhook_payload"],
        json!({
            "block_ref": "head",
            "dataset_id": foo_dataset_id.to_string(),
            "is_breaking_change": false,
            "new_hash": head_3.to_string(),
            "old_hash": head_1.to_string(),
            "owner_account_id": TEST_ACCOUNT_ID.to_string(),
            "version": 2,
        }),
    );
    pretty_assertions::assert_eq!(
        logical_plan.payload["webhook_watermark"],
        json!({ "head": head_3.to_string() }),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_breaking_when_delivered_head_rewritten() {
    let [head_2, head_3] = [2, 3].map(LinearDatasetHistory::head);
    let diverged_head = LinearDatasetHistory::diverged_head();

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_3);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    // The receiver has a head that is no longer in the history
    harness
        .set_delivered_head(subscription_id, &diverged_head)
        .await;

    let delivery_flow = harness
        .make_delivery_flow_new_data(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            Some(&head_2),
            vec![&head_3],
        )
        .await;

    pretty_assertions::assert_eq!(
        harness.build_webhook_payload(&delivery_flow).await,
        json!({
            "block_ref": "head",
            "dataset_id": foo_dataset_id.to_string(),
            "is_breaking_change": true,
            "new_hash": head_3.to_string(),
            "old_hash": diverged_head.to_string(),
            "owner_account_id": TEST_ACCOUNT_ID.to_string(),
            "version": 2,
        }),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_breaking_when_delivered_head_missing() {
    let [head_2, head_3] = [2, 3].map(LinearDatasetHistory::head);
    let missing_head = LinearDatasetHistory::missing_head();

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_3);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    // The receiver has a head that is not a block of the dataset
    harness
        .set_delivered_head(subscription_id, &missing_head)
        .await;

    let delivery_flow = harness
        .make_delivery_flow_new_data(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            Some(&head_2),
            vec![&head_3],
        )
        .await;

    pretty_assertions::assert_eq!(
        harness.build_webhook_payload(&delivery_flow).await,
        json!({
            "block_ref": "head",
            "dataset_id": foo_dataset_id.to_string(),
            "is_breaking_change": true,
            "new_hash": head_3.to_string(),
            "old_hash": missing_head.to_string(),
            "owner_account_id": TEST_ACCOUNT_ID.to_string(),
            "version": 2,
        }),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_breaking_when_reset_before_delivered_head() {
    let [head_2, head_3] = [2, 3].map(LinearDatasetHistory::head);

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_2);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    // The receiver has 3, then the dataset is reset back to 2
    harness.set_delivered_head(subscription_id, &head_3).await;

    let delivery_flow = harness
        .make_delivery_flow_breaking(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            Some(&head_3),
            &head_2,
        )
        .await;

    pretty_assertions::assert_eq!(
        harness.build_webhook_payload(&delivery_flow).await,
        json!({
            "block_ref": "head",
            "dataset_id": foo_dataset_id.to_string(),
            "is_breaking_change": true,
            "new_hash": head_2.to_string(),
            "old_hash": head_3.to_string(),
            "owner_account_id": TEST_ACCOUNT_ID.to_string(),
            "version": 2,
        }),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_reports_resets_announced_out_of_order() {
    let [head_1, head_2, head_3] = [1, 2, 3].map(LinearDatasetHistory::head);

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_1);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    // The receiver has 3; the dataset was reset to 2 and then to 1, and only
    // the reset to 2 triggered this delivery
    harness.set_delivered_head(subscription_id, &head_3).await;

    let delivery_flow = harness
        .make_delivery_flow_breaking(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            Some(&head_3),
            &head_2,
        )
        .await;

    pretty_assertions::assert_eq!(
        harness.build_webhook_payload(&delivery_flow).await,
        json!({
            "block_ref": "head",
            "dataset_id": foo_dataset_id.to_string(),
            "is_breaking_change": true,
            "new_hash": head_1.to_string(),
            "old_hash": head_3.to_string(),
            "owner_account_id": TEST_ACCOUNT_ID.to_string(),
            "version": 2,
        }),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_unsupported_event_type() {
    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventType::try_new("DATASET.UNKNOWN").unwrap();

    let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");

    let delivery_flow = harness
        .make_delivery_flow_new_data(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            None,
            vec![&new_head],
        )
        .await;

    assert_matches!(
        harness.try_build_task_logical_plan(&delivery_flow).await,
        Err(_)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_non_dataset_resource_update() {
    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);

    let delivery_flow = harness
        .make_delivery_flow_with_update(Some(&foo_dataset_id), "other-resource", &foo_dataset_id)
        .await;

    assert_matches!(
        harness.try_build_task_logical_plan(&delivery_flow).await,
        Err(_)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_logical_plan_update_of_other_dataset() {
    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let bar_dataset_id = odf::DatasetID::new_seeded_ed25519(b"bar");
    harness.register_dataset(&foo_dataset_id);

    let delivery_flow = harness
        .make_delivery_flow_with_update(
            Some(&foo_dataset_id),
            DATASET_RESOURCE_TYPE,
            &bar_dataset_id,
        )
        .await;

    assert_matches!(
        harness.try_build_task_logical_plan(&delivery_flow).await,
        Err(_)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_task_resource() {
    let head_1 = LinearDatasetHistory::head(1);

    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);
    harness.set_dataset_head(&foo_dataset_id, &head_1);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    let delivery_flow = harness
        .make_delivery_flow_new_data(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            None,
            vec![&head_1],
        )
        .await;

    let target = harness.dataset_handle(&foo_dataset_id).await;
    let payload = harness.build_webhook_payload(&delivery_flow).await;

    let task = harness.build_task_request(&delivery_flow).await.unwrap();

    pretty_assertions::assert_eq!(task.account, target.account);
    pretty_assertions::assert_eq!(
        task.spec,
        TaskResourceSpecInput::Canonical(
            WebhookDeliveryTaskKind::spec(&TaskSpecWebhookDelivery {
                common: TaskSpecCommon::default(),
                params: WebhookDeliveryParams {
                    target: Some(target),
                    subscription: *subscription_id.as_ref(),
                    event_type: event_type.to_string(),
                    payload: payload.as_object().unwrap().clone(),
                    watermark: Some(json!({ "head": head_1.to_string() })),
                    retry_policy: None,
                },
            })
            .unwrap()
        )
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_without_a_dataset_is_left_to_the_legacy_task_system() {
    let deleted_dataset_id = odf::DatasetID::new_seeded_ed25519(b"deleted");

    for scope_dataset_id in [None, Some(&deleted_dataset_id)] {
        let harness = FlowControllerWebhookDeliverHarness::new();
        let delivery_flow = harness
            .make_delivery_flow_with_update(
                scope_dataset_id,
                DATASET_RESOURCE_TYPE,
                &deleted_dataset_id,
            )
            .await;

        assert!(harness.build_task_request(&delivery_flow).await.is_none());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_failures_are_recorded_as_by_the_legacy_task_system() {
    let harness = FlowControllerWebhookDeliverHarness::new();
    let (delivery_flow, mut subscription) = harness.make_delivery_flow_with_subscription().await;
    let target_url = subscription.target_url().clone();

    let cases = [
        (
            WebhookDeliveryFailureReason::FailedToConnect,
            None,
            TaskErrorWebhookDelivery::FailedToConnect(WebhookSendFailedToConnectError {
                target_url: target_url.clone(),
            }),
        ),
        (
            WebhookDeliveryFailureReason::ConnectionTimeout,
            None,
            TaskErrorWebhookDelivery::ConnectionTimeout(WebhookSendConnectionTimeoutError {
                target_url: target_url.clone(),
                timeout: WebhooksConfig::default().delivery_timeout.to_std().unwrap(),
            }),
        ),
        (
            WebhookDeliveryFailureReason::UnsuccessfulResponse,
            Some(503),
            TaskErrorWebhookDelivery::UnsuccessfulResponse(WebhookUnsuccessfulResponseError {
                target_url,
                status_code: 503,
            }),
        ),
    ];

    for (reason, response_status, expected_error) in cases.clone() {
        assert_eq!(
            harness
                .map_delivery_failure(&delivery_flow, reason, response_status)
                .await,
            TaskOutcome::Failed(expected_error.into_task_error())
        );
    }

    // A subscription removed in the meantime still tells its URL
    subscription.remove().unwrap();
    harness.save_subscription(&mut subscription).await;

    let [(reason, response_status, expected_error), ..] = cases;
    assert_eq!(
        harness
            .map_delivery_failure(&delivery_flow, reason, response_status)
            .await,
        TaskOutcome::Failed(expected_error.into_task_error())
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_failure_of_an_unknown_subscription_is_a_general_error() {
    let harness = FlowControllerWebhookDeliverHarness::new();
    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let delivery_flow = harness
        .make_delivery_flow_with_update(
            Some(&foo_dataset_id),
            DATASET_RESOURCE_TYPE,
            &foo_dataset_id,
        )
        .await;

    assert_eq!(
        harness
            .map_delivery_failure(
                &delivery_flow,
                WebhookDeliveryFailureReason::FailedToConnect,
                None
            )
            .await,
        TaskOutcome::Failed(TaskError::general("The delivery failed", true))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_outcomes_other_than_a_failed_delivery() {
    use odf::metadata::tasks as odf_tasks;

    let harness = FlowControllerWebhookDeliverHarness::new();
    let (delivery_flow, _) = harness.make_delivery_flow_with_subscription().await;

    let cases = [
        (
            TaskPayload::to_success(&WebhookDeliveryResultPayload {
                attempts: 1,
                response_status: 200,
            })
            .unwrap(),
            TaskOutcome::Success(TaskResult::empty()),
        ),
        (
            odf_tasks::TaskOutcome::NoOp(odf_tasks::TaskOutcomeNoOp {}),
            TaskOutcome::Success(TaskResult::empty()),
        ),
        (
            FlowControllerWebhookDeliverHarness::failed(false, None),
            TaskOutcome::Failed(TaskError::general("The delivery failed", false)),
        ),
        (
            odf_tasks::TaskOutcome::Cancelled(odf_tasks::TaskOutcomeCancelled {}),
            TaskOutcome::Cancelled,
        ),
    ];

    for (outcome, expected_outcome) in cases {
        assert_eq!(
            harness.map_task_outcome(&delivery_flow, outcome).await,
            expected_outcome
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_delivery_propagate_success_causes_no_interaction() {
    let harness = FlowControllerWebhookDeliverHarness::new();

    let foo_dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    harness.register_dataset(&foo_dataset_id);

    let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());
    let event_type = WebhookEventTypeCatalog::dataset_ref_updated();

    let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");

    let delivery_flow = harness
        .make_delivery_flow_new_data(
            FlowID::new(1),
            subscription_id,
            &event_type,
            &foo_dataset_id,
            None,
            vec![&new_head],
        )
        .await;

    harness.propagate_success(&delivery_flow).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct FlowControllerWebhookDeliverHarness {
    controller: Arc<FlowControllerWebhookDeliver>,
    fake_dataset_entry_service: Arc<FakeDatasetEntryService>,
    fake_dataset_reference_service: Arc<FakeDatasetReferenceService>,
    flow_event_store: Arc<dyn FlowEventStore>,
    subscription_event_store: Arc<dyn WebhookSubscriptionEventStore>,
    watermarks: DatasetWebhookWatermarks,
}

impl FlowControllerWebhookDeliverHarness {
    fn new() -> Self {
        Self::with_overrides(MockFlowSensorDispatcher::new())
    }

    fn with_overrides(mock_flow_sensor_dispatcher: MockFlowSensorDispatcher) -> Self {
        let mut b = dill::CatalogBuilder::new();
        b.add::<FlowControllerWebhookDeliver>()
            .add::<InMemoryFlowEventStore>()
            .add::<InMemoryFlowSystemEventBridge>()
            .add::<InMemoryWakeupHub>()
            .add::<WakeupListenerMetrics>()
            .add::<SystemTimeSourceDefault>()
            .add::<FakeDatasetEntryService>()
            .add::<FakeDatasetReferenceService>()
            .add::<InMemoryWebhookSubscriptionEventStore>()
            .add::<WebhookSubscriptionQueryServiceImpl>()
            .add_value(WebhooksConfig::default())
            .add_value(mock_flow_sensor_dispatcher)
            .bind::<dyn FlowSensorDispatcher, MockFlowSensorDispatcher>()
            .add_value(LinearDatasetHistory::increments())
            .bind::<dyn DatasetIncrementQueryService, MockDatasetIncrementQueryService>();
        DatasetWebhookWatermarks::register(&mut b);

        let catalog = b.build();
        Self {
            controller: catalog.get_one().unwrap(),
            fake_dataset_entry_service: catalog.get_one().unwrap(),
            fake_dataset_reference_service: catalog.get_one().unwrap(),
            flow_event_store: catalog.get_one().unwrap(),
            subscription_event_store: catalog.get_one().unwrap(),
            watermarks: DatasetWebhookWatermarks::from_catalog(&catalog),
        }
    }

    async fn set_delivered_head(
        &self,
        subscription_id: WebhookSubscriptionID,
        head: &odf::Multihash,
    ) {
        self.watermarks
            .set_delivered_head(subscription_id, head)
            .await;
    }

    fn register_dataset(&self, dataset_id: &odf::DatasetID) {
        self.fake_dataset_entry_service.add_entry(DatasetEntry {
            handle: odf::DatasetHandle::new_with_seeded_id(
                odf::ResourceOwnerHandle::new_user(
                    odf::ResourceID::new(uuid::Uuid::new_v4()),
                    TEST_ACCOUNT_ID.clone(),
                    DEFAULT_ACCOUNT_NAME.clone(),
                ),
                dataset_id.clone(),
                odf::DatasetName::new_unchecked("foo"),
                odf::DatasetKind::Root,
            ),
            created_at: Utc::now(),
        });
    }

    fn set_dataset_head(&self, dataset_id: &odf::DatasetID, head: &odf::Multihash) {
        self.fake_dataset_reference_service
            .set_head(dataset_id, head);
    }

    async fn dataset_handle(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> odf::metadata::datasets::DatasetHandle {
        self.fake_dataset_entry_service
            .resolve_dataset_handle(&dataset_id.clone().into(), None)
            .await
            .unwrap()
            .unwrap()
    }

    async fn save_subscription(&self, subscription: &mut WebhookSubscription) {
        subscription
            .save(self.subscription_event_store.as_ref())
            .await
            .unwrap();
    }

    async fn make_delivery_flow_new_data(
        &self,
        flow_id: FlowID,
        subscription_id: WebhookSubscriptionID,
        event_type: &WebhookEventType,
        dataset_id: &odf::DatasetID,
        old_head_maybe: Option<&odf::Multihash>,
        new_heads: Vec<&odf::Multihash>,
    ) -> FlowState {
        assert_ne!(new_heads.len(), 0);

        let mut flow = Flow::new(
            Utc::now(),
            flow_id,
            webhook_deliver_binding(subscription_id, event_type, Some(dataset_id)),
            FlowActivationCause::ResourceUpdate(FlowActivationCauseResourceUpdate {
                activation_time: Utc::now(),
                changes: ResourceChanges::NewData(ResourceDataChanges {
                    blocks_added: 1,
                    records_added: 5,
                    new_watermark: None,
                }),
                resource_type: DATASET_RESOURCE_TYPE.to_string(),
                details: json!({
                    "dataset_id": dataset_id.to_string(),
                    "new_head": new_heads[0].to_string(),
                    "old_head_maybe": old_head_maybe.map(ToString::to_string),
                    "source": {
                        "UpstreamFlow": {
                            "flow_id": 0,
                            "flow_type": FLOW_TYPE_DATASET_INGEST,
                            "maybe_flow_config_snapshot": null,
                        }
                    }
                }),
            }),
            None,
            None,
        );

        for i in 1..new_heads.len() {
            flow.add_activation_cause_if_unique(
                Utc::now(),
                FlowActivationCause::ResourceUpdate(FlowActivationCauseResourceUpdate {
                    activation_time: Utc::now(),
                    changes: ResourceChanges::NewData(ResourceDataChanges {
                        blocks_added: 1,
                        records_added: 5,
                        new_watermark: None,
                    }),
                    resource_type: DATASET_RESOURCE_TYPE.to_string(),
                    details: json!({
                        "dataset_id": dataset_id.to_string(),
                        "new_head": new_heads[i].to_string(),
                        "old_head_maybe": new_heads[i - 1].to_string(),
                        "source": {
                            "ExternallyDetectedChange": serde_json::Value::Null,
                        }
                    }),
                }),
            )
            .unwrap();
        }

        flow.save(self.flow_event_store.as_ref()).await.unwrap();
        flow.into()
    }

    async fn make_delivery_flow_breaking(
        &self,
        flow_id: FlowID,
        subscription_id: WebhookSubscriptionID,
        event_type: &WebhookEventType,
        dataset_id: &odf::DatasetID,
        old_head_maybe: Option<&odf::Multihash>,
        new_head: &odf::Multihash,
    ) -> FlowState {
        let mut flow = Flow::new(
            Utc::now(),
            flow_id,
            webhook_deliver_binding(subscription_id, event_type, Some(dataset_id)),
            FlowActivationCause::ResourceUpdate(FlowActivationCauseResourceUpdate {
                activation_time: Utc::now(),
                changes: ResourceChanges::Breaking,
                resource_type: DATASET_RESOURCE_TYPE.to_string(),
                details: json!({
                    "dataset_id": dataset_id.to_string(),
                    "new_head": new_head.to_string(),
                    "old_head_maybe": old_head_maybe.map(ToString::to_string),
                    "source": {
                        "UpstreamFlow": {
                            "flow_id": 0,
                            "flow_type": FLOW_TYPE_DATASET_INGEST,
                            "maybe_flow_config_snapshot": null,
                        }
                    }
                }),
            }),
            None,
            None,
        );
        flow.save(self.flow_event_store.as_ref()).await.unwrap();
        flow.into()
    }

    /// A `DATASET.REF.UPDATED` delivery flow for `scope_dataset_id`, activated
    /// by an update of `resource_type` that reports `updated_dataset_id`
    async fn make_delivery_flow_with_update(
        &self,
        scope_dataset_id: Option<&odf::DatasetID>,
        resource_type: &str,
        updated_dataset_id: &odf::DatasetID,
    ) -> FlowState {
        self.make_subscription_flow_with_update(
            WebhookSubscriptionID::new(Uuid::new_v4()),
            scope_dataset_id,
            resource_type,
            updated_dataset_id,
        )
        .await
    }

    /// A delivery flow of a stored subscription, with that subscription
    async fn make_delivery_flow_with_subscription(&self) -> (FlowState, WebhookSubscription) {
        let dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
        let subscription_id = WebhookSubscriptionID::new(Uuid::new_v4());

        let mut subscription = WebhookSubscription::new(
            subscription_id,
            Url::parse("https://example.com/webhook").unwrap(),
            WebhookSubscriptionLabel::try_new("test").unwrap(),
            Some(dataset_id.clone()),
            vec![WebhookEventTypeCatalog::dataset_ref_updated()],
            WebhookSubscriptionSecret::try_new(None, &SecretString::from("secret")).unwrap(),
        );
        self.save_subscription(&mut subscription).await;

        let flow = self
            .make_subscription_flow_with_update(
                subscription_id,
                Some(&dataset_id),
                DATASET_RESOURCE_TYPE,
                &dataset_id,
            )
            .await;
        (flow, subscription)
    }

    async fn make_subscription_flow_with_update(
        &self,
        subscription_id: WebhookSubscriptionID,
        scope_dataset_id: Option<&odf::DatasetID>,
        resource_type: &str,
        updated_dataset_id: &odf::DatasetID,
    ) -> FlowState {
        let event_type = WebhookEventTypeCatalog::dataset_ref_updated();
        let new_head = odf::Multihash::from_digest_sha3_256(b"new_head");

        let mut flow = Flow::new(
            Utc::now(),
            FlowID::new(1),
            webhook_deliver_binding(subscription_id, &event_type, scope_dataset_id),
            FlowActivationCause::ResourceUpdate(FlowActivationCauseResourceUpdate {
                activation_time: Utc::now(),
                changes: ResourceChanges::Breaking,
                resource_type: resource_type.to_string(),
                details: json!({
                    "dataset_id": updated_dataset_id.to_string(),
                    "new_head": new_head.to_string(),
                    "old_head_maybe": null,
                    "source": {
                        "ExternallyDetectedChange": serde_json::Value::Null,
                    }
                }),
            }),
            None,
            None,
        );
        flow.save(self.flow_event_store.as_ref()).await.unwrap();
        flow.into()
    }

    /// The webhook payload of the delivery's logical plan
    async fn build_webhook_payload(&self, flow_state: &FlowState) -> serde_json::Value {
        self.build_task_logical_plan(flow_state).await.payload["webhook_payload"].clone()
    }

    async fn build_task_logical_plan(&self, flow_state: &FlowState) -> LogicalPlan {
        self.try_build_task_logical_plan(flow_state).await.unwrap()
    }

    async fn try_build_task_logical_plan(
        &self,
        flow_state: &FlowState,
    ) -> Result<LogicalPlan, InternalError> {
        self.controller.build_task_logical_plan(flow_state).await
    }

    async fn build_task_request(&self, flow_state: &FlowState) -> Option<FlowTaskRequest> {
        self.controller
            .build_task_request(flow_state)
            .await
            .unwrap()
    }

    async fn map_task_outcome(
        &self,
        flow_state: &FlowState,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> TaskOutcome {
        self.controller
            .map_task_outcome(flow_state, outcome)
            .await
            .unwrap()
    }

    /// What the flow records for a failure the delivery worker reports
    async fn map_delivery_failure(
        &self,
        flow_state: &FlowState,
        reason: WebhookDeliveryFailureReason,
        response_status: Option<u16>,
    ) -> TaskOutcome {
        let error = WebhookDeliveryFailed {
            reason,
            response_status,
        };
        self.map_task_outcome(
            flow_state,
            Self::failed(true, Some(error.to_task_error().unwrap())),
        )
        .await
    }

    fn failed(
        recoverable: bool,
        error: Option<odf::metadata::tasks::TaskError>,
    ) -> odf::metadata::tasks::TaskOutcome {
        odf::metadata::tasks::TaskOutcome::Failed(odf::metadata::tasks::TaskOutcomeFailed {
            message: "The delivery failed".to_string(),
            recoverable,
            error,
        })
    }

    async fn propagate_success(&self, flow_state: &FlowState) {
        let task_result = TaskResult::empty();

        self.controller
            .propagate_success(flow_state, &task_result, Utc::now())
            .await
            .unwrap();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
