// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use database_common::transaction;
use dill::{component, interface};
use kamu_webhooks::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component(pub)]
#[interface(dyn WebhookDeliveryWorker)]
pub struct WebhookDeliveryWorkerImpl {
    catalog: dill::Catalog,
    webhook_sender: Arc<dyn WebhookSender>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl WebhookDeliveryWorker for WebhookDeliveryWorkerImpl {
    async fn deliver_webhook(
        &self,
        webhook_delivery_id: WebhookDeliveryID,
        webhook_subscription_id: WebhookSubscriptionID,
        event_type: WebhookEventType,
        payload: serde_json::Value,
        watermark: Option<WebhookWatermark>,
    ) -> Result<(), WebhookDeliveryError> {
        let attempt = WebhookDeliveryAttempt::only(webhook_delivery_id);

        // Record the delivery and prepare its headers
        let request = transaction!(
            |webhook_delivery_service: Arc<dyn WebhookDeliveryService>| {
                webhook_delivery_service
                    .prepare_attempt(&attempt, webhook_subscription_id, &event_type, payload)
                    .await?
            }
        );

        // Send the webhook, with no transaction open
        let target_url = request.target_url.clone();
        let webhook_response = self
            .webhook_sender
            .send_webhook(request.target_url, request.payload_bytes, request.headers)
            .await?;

        // Write the response back to the database
        let response_status = webhook_response.status_code;
        transaction!(
            |webhook_delivery_service: Arc<dyn WebhookDeliveryService>| {
                webhook_delivery_service
                    .record_response(
                        &attempt,
                        webhook_subscription_id,
                        &event_type,
                        webhook_response,
                        watermark,
                    )
                    .await?;
            }
        );

        // Fail delivery, unless the response is successful
        if response_status.is_success() {
            Ok(())
        } else {
            Err(WebhookDeliveryError::UnsuccessfulResponse(
                WebhookUnsuccessfulResponseError {
                    target_url,
                    status_code: response_status.as_u16(),
                },
            ))
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
