// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::TaskErrorPayload;
use serde::{Deserialize, Serialize};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The receiver did not accept the event; tells about the last attempt. Leaves
/// out the URL of the receiver, which may contain a token
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct WebhookDeliveryFailed {
    pub reason: WebhookDeliveryFailureReason,
    /// For [`WebhookDeliveryFailureReason::UnsuccessfulResponse`]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_status: Option<u16>,
}

impl TaskErrorPayload for WebhookDeliveryFailed {
    const KIND: &'static str = "WebhookDeliveryFailed";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::EnumIter)]
pub enum WebhookDeliveryFailureReason {
    FailedToConnect,
    ConnectionTimeout,
    UnsuccessfulResponse,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
