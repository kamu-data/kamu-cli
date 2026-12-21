// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use uuid::Uuid;

use crate::{KamuTaskSpec, TaskSpecCommon, TaskSpecCommonInput};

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark: Option<serde_json::Value>,
    #[serde_as(as = "Option<odf::metadata::serde::yaml::flows::RetryPolicy>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<odf::metadata::flows::RetryPolicy>,
}

impl WebhookDeliveryInputParams {
    /// The stored form, before the target is resolved
    pub(crate) fn into_unresolved(self) -> WebhookDeliveryParams {
        WebhookDeliveryParams {
            target: None,
            subscription: self.subscription,
            event_type: self.event_type,
            payload: self.payload,
            watermark: self.watermark,
            retry_policy: self.retry_policy,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
