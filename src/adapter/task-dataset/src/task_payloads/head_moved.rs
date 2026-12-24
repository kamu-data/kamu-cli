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

/// `HEAD` of the target is not where the task needs it, as another writer moved
/// it; nothing was committed
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct HeadMoved {
    /// The head the task was based on, or the one its spec expects
    pub expected_head: Option<odf::Multihash>,
    /// The head it found, when known
    pub actual_head: Option<odf::Multihash>,
}

impl TaskErrorPayload for HeadMoved {
    const KIND: &'static str = "HeadMoved";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
