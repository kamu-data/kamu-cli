// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/// Task kinds Kamu adds to ODF's, named by their full schema URI as RFC-019
/// asks of custom kinds
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, strum::EnumString, strum::IntoStaticStr, strum::EnumIter,
)]
pub enum KamuTaskKind {
    #[strum(serialize = "https://kamu.dev/schemas/tasks/v1alpha1/PollingIngest")]
    PollingIngest,
    #[strum(serialize = "https://kamu.dev/schemas/tasks/v1alpha1/ResetToMetadata")]
    ResetToMetadata,
    #[strum(serialize = "https://kamu.dev/schemas/tasks/v1alpha1/WebhookDelivery")]
    WebhookDelivery,
    #[strum(serialize = "https://kamu.dev/schemas/tasks/v1alpha1/Probe")]
    Probe,
}

impl KamuTaskKind {
    pub fn uri(self) -> &'static str {
        self.into()
    }

    /// Whether a `kind` value names a custom kind rather than an ODF one
    pub(crate) fn is_uri(kind: &str) -> bool {
        kind.contains("://")
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
