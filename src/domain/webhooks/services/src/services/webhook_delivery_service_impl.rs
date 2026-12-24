// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use dill::{component, interface};
use kamu_webhooks::*;

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component(pub)]
#[interface(dyn WebhookDeliveryService)]
pub struct WebhookDeliveryServiceImpl {
    webhook_subscription_event_store: Arc<dyn WebhookSubscriptionEventStore>,
    webhook_delivery_repo: Arc<dyn WebhookDeliveryRepository>,
    webhook_watermark_repo: Arc<dyn WebhookWatermarkRepository>,
    webhook_signer: Arc<dyn WebhookSigner>,
}

impl WebhookDeliveryServiceImpl {
    fn generate_headers(
        &self,
        subscription: &WebhookSubscription,
        attempt: &WebhookDeliveryAttempt,
        event_type: &WebhookEventType,
        payload_bytes: &[u8],
        created_at: DateTime<Utc>,
    ) -> Result<http::HeaderMap, InternalError> {
        let rfc9421_headers = self.webhook_signer.generate_rfc9421_headers(
            subscription.secret(),
            created_at,
            payload_bytes,
            subscription.target_url(),
        );

        tracing::debug!(?rfc9421_headers, "Generated RFC 9421 headers");

        let mut headers = http::HeaderMap::new();

        // Basic headers
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );

        // RFC 9421 headers
        headers.insert(
            http::header::HeaderName::from_static(HEADER_CONTENT_DIGEST),
            http::HeaderValue::from_str(&rfc9421_headers.content_digest).int_err()?,
        );
        headers.insert(
            http::header::HeaderName::from_static(HEADER_SIGNATURE),
            http::HeaderValue::from_str(&rfc9421_headers.signature).int_err()?,
        );
        headers.insert(
            http::header::HeaderName::from_static(HEADER_SIGNATURE_INPUT),
            http::HeaderValue::from_str(&rfc9421_headers.signature_input).int_err()?,
        );

        // Custom headers
        headers.insert(
            http::header::HeaderName::from_static(HEADER_WEBHOOK_TIMESTAMP),
            http::HeaderValue::from_str(&created_at.timestamp().to_string()).int_err()?,
        );
        headers.insert(
            http::header::HeaderName::from_static(HEADER_WEBHOOK_DELIVERY_ID),
            http::HeaderValue::from_str(&attempt.delivery_id.to_string()).int_err()?,
        );
        headers.insert(
            http::header::HeaderName::from_static(HEADER_WEBHOOK_SUBSCRIPTION_ID),
            http::HeaderValue::from_str(&subscription.id().to_string()).int_err()?,
        );
        headers.insert(
            http::header::HeaderName::from_static(HEADER_WEBHOOK_EVENT_TYPE),
            http::HeaderValue::from_str(event_type.as_ref()).int_err()?,
        );
        headers.insert(
            http::header::HeaderName::from_static(HEADER_WEBHOOK_DELIVERY_ATTEMPT),
            http::HeaderValue::from(attempt.number),
        );

        Ok(headers)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl WebhookDeliveryService for WebhookDeliveryServiceImpl {
    #[tracing::instrument(level = "debug", skip_all, fields(?attempt, %webhook_subscription_id))]
    async fn prepare_attempt(
        &self,
        attempt: &WebhookDeliveryAttempt,
        webhook_subscription_id: WebhookSubscriptionID,
        event_type: &WebhookEventType,
        payload: serde_json::Value,
    ) -> Result<PreparedWebhookRequest, InternalError> {
        let subscription = WebhookSubscription::load(
            &webhook_subscription_id,
            self.webhook_subscription_event_store.as_ref(),
        )
        .await
        .int_err()?;

        let payload_bytes = bytes::Bytes::from(serde_json::to_vec(&payload).int_err()?);

        let created_at = Utc::now();

        let headers = self.generate_headers(
            &subscription,
            attempt,
            event_type,
            &payload_bytes,
            created_at,
        )?;

        tracing::debug!(?headers, "Webhook delivery headers generated");

        let delivery = WebhookDelivery::new(
            attempt.record_id,
            subscription.id(),
            event_type.clone(),
            WebhookRequest {
                headers: headers.clone(),
                started_at: created_at,
                payload,
            },
        );

        self.webhook_delivery_repo
            .create(delivery)
            .await
            .int_err()?;

        Ok(PreparedWebhookRequest {
            target_url: subscription.target_url().clone(),
            headers,
            payload_bytes,
        })
    }

    #[tracing::instrument(level = "debug", skip_all, fields(?attempt, %webhook_subscription_id))]
    async fn record_response(
        &self,
        attempt: &WebhookDeliveryAttempt,
        webhook_subscription_id: WebhookSubscriptionID,
        event_type: &WebhookEventType,
        response: WebhookResponse,
        watermark: Option<WebhookWatermark>,
    ) -> Result<(), InternalError> {
        let is_success = response.status_code.is_success();

        self.webhook_delivery_repo
            .update_response(attempt.record_id, response)
            .await
            .int_err()?;

        if is_success && let Some(watermark) = watermark {
            self.webhook_watermark_repo
                .set_watermark(webhook_subscription_id, event_type, watermark)
                .await?;
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
