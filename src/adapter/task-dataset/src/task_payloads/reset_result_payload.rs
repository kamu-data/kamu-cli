// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_core::ResetResult;
use serde::{Deserialize, Serialize};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Result of a successful `Reset` task
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "ResetResult", rename_all = "camelCase")]
pub struct ResetResultPayload {
    /// `HEAD` before the reset
    pub old_block_hash: odf::Multihash,
    /// `HEAD` after the reset
    pub new_block_hash: odf::Multihash,
}

impl TryFrom<&ResetResult> for ResetResultPayload {
    type Error = InternalError;

    fn try_from(result: &ResetResult) -> Result<Self, Self::Error> {
        let Some(old_head) = &result.old_head else {
            return Err(InternalError::new("The dataset had no head to reset"));
        };
        Ok(Self {
            old_block_hash: old_head.clone(),
            new_block_hash: result.new_head.clone(),
        })
    }
}

impl From<ResetResultPayload> for ResetResult {
    fn from(payload: ResetResultPayload) -> Self {
        Self {
            old_head: Some(payload.old_block_hash),
            new_head: payload.new_block_hash,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
