// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Stored form of the plan of a pull into a local dataset, which shows what the
/// pull started from. It is never followed: a later attempt pulls into the
/// dataset as it is by then
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "SyncFromPlan", rename_all = "camelCase")]
pub struct SyncFromPlanPayload {
    /// Head of the local dataset that the commit expects. None for a dataset
    /// without one
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head: Option<odf::Multihash>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
