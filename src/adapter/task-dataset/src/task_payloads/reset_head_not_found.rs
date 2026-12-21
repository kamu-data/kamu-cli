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

/// The dataset stores no block with the hash to reset to
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ResetHeadNotFound {
    pub new_block_hash: odf::Multihash,
}

impl TaskErrorPayload for ResetHeadNotFound {
    const KIND: &'static str = "ResetHeadNotFound";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
