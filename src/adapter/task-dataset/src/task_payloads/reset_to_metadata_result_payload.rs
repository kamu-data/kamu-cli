// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_core::CompactionResult;
use serde::{Deserialize, Serialize};

use crate::RewrittenChain;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Result of a successful `ResetToMetadata` task
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "ResetToMetadataResult")]
pub struct ResetToMetadataResultPayload {
    #[serde(flatten)]
    pub chain: RewrittenChain,
}

impl TryFrom<&CompactionResult> for ResetToMetadataResultPayload {
    type Error = InternalError;

    fn try_from(result: &CompactionResult) -> Result<Self, Self::Error> {
        Ok(Self {
            chain: result.try_into()?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
