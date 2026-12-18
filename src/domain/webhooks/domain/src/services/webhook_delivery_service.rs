// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;

use crate::{
    WebhookDeliveryID,
    WebhookEventType,
    WebhookResponse,
    WebhookSubscriptionID,
    WebhookWatermark,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The steps of a delivery around the sending, each in the transaction of the
/// caller
#[async_trait::async_trait]
pub trait WebhookDeliveryService: Send + Sync {
    /// Signs the request of an attempt and records it. The caller decides
    /// whether the status of the subscription allows a delivery
    async fn prepare_attempt(
        &self,
        attempt: &WebhookDeliveryAttempt,
        webhook_subscription_id: WebhookSubscriptionID,
        event_type: &WebhookEventType,
        payload: serde_json::Value,
    ) -> Result<PreparedWebhookRequest, InternalError>;

    /// Records the response to an attempt. A successful one moves the
    /// watermark of the event type to `watermark`, when given
    async fn record_response(
        &self,
        attempt: &WebhookDeliveryAttempt,
        webhook_subscription_id: WebhookSubscriptionID,
        event_type: &WebhookEventType,
        response: WebhookResponse,
        watermark: Option<WebhookWatermark>,
    ) -> Result<(), InternalError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// One sending of a delivery
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookDeliveryAttempt {
    /// Sent to the receiver, the same for every attempt of the delivery
    pub delivery_id: WebhookDeliveryID,
    /// Sent to the receiver, starting at 1
    pub number: u32,
    /// Identifies the [`crate::WebhookDelivery`] that records this attempt
    pub record_id: WebhookDeliveryID,
}

impl WebhookDeliveryAttempt {
    /// For a delivery that is sent once
    pub fn only(delivery_id: WebhookDeliveryID) -> Self {
        Self {
            delivery_id,
            number: 1,
            record_id: delivery_id,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What [`crate::WebhookSender`] sends
#[derive(Debug, Clone)]
pub struct PreparedWebhookRequest {
    pub target_url: url::Url,
    pub headers: http::HeaderMap,
    pub payload_bytes: bytes::Bytes,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
