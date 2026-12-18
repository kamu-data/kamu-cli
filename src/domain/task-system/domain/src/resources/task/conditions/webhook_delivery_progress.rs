// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_URI: &str =
    "https://kamu.dev/schemas/tasks/v1alpha1/WebhookDeliveryProgress";
pub const TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_DOC: &str =
    include_str!("../../../../../schemas/tasks/v1alpha1/WebhookDeliveryProgress.json");

/// How often a `WebhookDelivery` task has sent its event. Written before each
/// attempt, so that a worker taking over knows which attempts may have reached
/// the receiver.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct WebhookDeliveryProgress {
    /// Number of the latest attempt, starting at 1
    pub attempt: u32,
    /// Identifies the record of the latest attempt's request and response
    pub attempt_id: Uuid,
    /// Attempts that failed. One cut off while sending is not among them
    pub failed_attempts: u32,
}

impl odf::metadata::resources::ResourceExtensionType for WebhookDeliveryProgress {
    fn type_uri_str() -> &'static str {
        TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_URI
    }

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        serde_json::to_value(self)
    }

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value)
    }
}

impl odf::metadata::resources::ResourceConditionType for WebhookDeliveryProgress {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
