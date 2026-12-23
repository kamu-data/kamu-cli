// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::{
    ConcurrencyKey,
    KamuTaskSpec,
    TaskKindDocuments,
    TaskResourceSpec,
    TaskSpecCanonicalizationError,
    TaskSpecCommon,
    TaskSpecCommonInput,
    TypedTaskKind,
};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use uuid::Uuid;

use crate::WebhookRetrySchedule;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Delivers one event to one webhook subscription.
///
/// Kamu's webhook subscriptions, which ODF does not model: ODF's
/// `WebhookCall` sends a payload to a `WebhookEndpoint` as a step of a flow.
pub type TaskSpecWebhookDelivery = KamuTaskSpec<TaskSpecCommon, WebhookDeliveryParams>;

pub type TaskSpecInputWebhookDelivery =
    KamuTaskSpec<TaskSpecCommonInput, WebhookDeliveryInputParams>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct WebhookDeliveryParams {
    /// The dataset the subscription belongs to
    #[serde_as(as = "Option<odf::metadata::serde::yaml::datasets::DatasetHandle>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<odf::metadata::datasets::DatasetHandle>,
    /// Webhook subscription ID
    pub subscription: Uuid,
    pub event_type: String,
    pub payload: serde_json::Map<String, serde_json::Value>,
    /// The subscription cursor this delivery reaches, opaque per event type.
    /// Recorded only for a delivery that the node created
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark: Option<serde_json::Value>,
    #[serde_as(as = "Option<odf::metadata::serde::yaml::flows::RetryPolicy>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<odf::metadata::flows::RetryPolicy>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct WebhookDeliveryInputParams {
    #[serde_as(
        as = "Option<odf::metadata::serde::yaml::StructOrString<odf::metadata::serde::yaml::datasets::DatasetRef>>"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<odf::metadata::datasets::DatasetRef>,
    pub subscription: Uuid,
    pub event_type: String,
    pub payload: serde_json::Map<String, serde_json::Value>,
    #[serde_as(as = "Option<odf::metadata::serde::yaml::flows::RetryPolicy>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<odf::metadata::flows::RetryPolicy>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Kamu's `WebhookDelivery`. Deliveries to one subscription run one at a time
pub struct WebhookDeliveryTaskKind;

impl TypedTaskKind for WebhookDeliveryTaskKind {
    const KIND: &'static str = "https://kamu.dev/schemas/tasks/v1alpha1/WebhookDelivery";
    const HAS_TARGET: bool = true;

    const DOCUMENTS: Option<TaskKindDocuments> = Some(TaskKindDocuments {
        stored: include_str!("../../schemas/tasks/v1alpha1/WebhookDelivery.json"),
        input: include_str!("../../schemas/tasks/v1alpha1/WebhookDeliveryInput.json"),
    });
    type Spec = TaskSpecWebhookDelivery;

    fn read_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self::Spec, serde_json::Error> {
        TaskSpecWebhookDelivery::from_fields(fields)
    }

    fn write_fields(
        spec: &Self::Spec,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
        spec.to_fields()
    }

    fn check_manifest_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), serde_json::Error> {
        TaskSpecInputWebhookDelivery::from_fields(fields).map(|_| ())
    }

    fn canonicalized(spec: Self::Spec) -> Result<Self::Spec, TaskSpecCanonicalizationError> {
        if !WebhookRetrySchedule::new(spec.params.retry_policy.as_ref()).is_within_limits() {
            return Err(TaskSpecCanonicalizationError::refused(format!(
                "retryPolicy may allow at most {} attempts, and at most {} seconds between them \
                 in total",
                WebhookRetrySchedule::MAX_ATTEMPTS,
                WebhookRetrySchedule::MAX_TOTAL_DELAY.as_secs()
            )));
        }
        Ok(spec)
    }

    fn concurrency_key(spec: &TaskResourceSpec) -> Option<ConcurrencyKey> {
        let spec = Self::read(spec).ok()?;
        Some(ConcurrencyKey::new(spec.params.subscription.to_string()))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use kamu_task_system_services::testing::{
        TypedTaskKindApply as Apply,
        assert_kind_documents_match,
    };
    use pretty_assertions::assert_eq;
    use serde_json::{Value, json};

    use super::*;

    fn delivery(extra: Value) -> Value {
        let mut manifest = json!({
            "kind": WebhookDeliveryTaskKind::KIND,
            "target": "Dataset:foo",
            "subscription": Uuid::from_u128(3),
            "eventType": "DATASET.REF.UPDATED",
            "payload": {"a": 1},
        });
        let Value::Object(extra) = extra else {
            panic!("extra fields must form an object");
        };
        manifest.as_object_mut().unwrap().extend(extra);
        manifest
    }

    #[test]
    fn test_a_delivery_round_trips_into_its_stored_form() {
        assert_eq!(
            Apply::canonical_json::<WebhookDeliveryTaskKind>(delivery(
                json!({"onFailure": "Continue"})
            )),
            json!({
                "kind": WebhookDeliveryTaskKind::KIND,
                "target": Apply::stored_target(),
                "subscription": Uuid::from_u128(3),
                "eventType": "DATASET.REF.UPDATED",
                "payload": {"a": 1},
                "onNoOp": "Continue",
                "onFailure": "Continue",
            })
        );
    }

    #[test]
    fn test_deliveries_to_one_subscription_queue_under_one_key() {
        assert_eq!(
            Apply::concurrency_key::<WebhookDeliveryTaskKind>(delivery(json!({}))),
            Some(Uuid::from_u128(3).to_string())
        );
    }

    #[test]
    fn test_a_delivery_may_not_wait_long_between_attempts() {
        let retrying = |min_delay: &str| {
            delivery(json!({"retryPolicy": {"maxAttempts": 2, "minDelay": min_delay}}))
        };

        Apply::canonical_json::<WebhookDeliveryTaskKind>(retrying("1m"));
        assert_eq!(
            Apply::refusal::<WebhookDeliveryTaskKind>(retrying("61s")),
            format!(
                "retryPolicy may allow at most {} attempts, and at most {} seconds between them \
                 in total",
                WebhookRetrySchedule::MAX_ATTEMPTS,
                WebhookRetrySchedule::MAX_TOTAL_DELAY.as_secs()
            )
        );
    }

    #[test]
    fn test_the_documents_of_a_delivery_match_its_spec() {
        assert_kind_documents_match::<WebhookDeliveryTaskKind>(
            &json!({
                "kind": WebhookDeliveryTaskKind::KIND,
                "name": "n",
                "serviceAccount": "User:bot",
                "onNoOp": "Break",
                "onFailure": "Continue",
                "target": "Dataset:alice/foo",
                "subscription": Uuid::from_u128(1),
                "eventType": "DATASET.REF.UPDATED",
                "payload": {},
                "retryPolicy": {"maxAttempts": 3},
            }),
            &["watermark"],
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
