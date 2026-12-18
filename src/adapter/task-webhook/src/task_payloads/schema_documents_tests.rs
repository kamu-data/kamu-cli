// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Keeps the published schema documents in step with the types that read and
//! write the same JSON

use kamu_task_system_services::testing::{
    assert_error_document_matches,
    assert_payload_document_matches,
};
use pretty_assertions::assert_eq;
use serde_json::{Value, json};
use strum::IntoEnumIterator as _;

use super::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const FAILED_DOCUMENT: &str = include_str!(
    "../../../../domain/task-system/schemas/tasks/v1alpha1/WebhookDeliveryFailed.json"
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_webhook_delivery_result_document_matches() {
    let result = WebhookDeliveryResultPayload {
        attempts: 1,
        response_status: 200,
    };

    assert_payload_document_matches(
        "WebhookDeliveryResult",
        include_str!(
            "../../../../domain/task-system/schemas/tasks/v1alpha1/WebhookDeliveryResult.json"
        ),
        &serde_json::to_value(result).unwrap(),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_webhook_delivery_failed_document_matches() {
    assert_error_document_matches(
        &WebhookDeliveryFailed {
            reason: WebhookDeliveryFailureReason::UnsuccessfulResponse,
            response_status: Some(500),
        },
        FAILED_DOCUMENT,
        &["responseStatus"],
    );

    let document: Value = serde_json::from_str(FAILED_DOCUMENT).unwrap();
    let reasons: Vec<WebhookDeliveryFailureReason> = WebhookDeliveryFailureReason::iter().collect();
    assert_eq!(document["properties"]["reason"]["enum"], json!(reasons));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
