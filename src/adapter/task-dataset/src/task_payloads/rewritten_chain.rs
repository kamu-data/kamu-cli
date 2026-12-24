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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a compaction or a reset to metadata did to the chain of the dataset
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RewrittenChain {
    /// `HEAD` of the chain that was replaced
    pub old_block_hash: odf::Multihash,
    /// `HEAD` of the new chain
    pub new_block_hash: odf::Multihash,
    pub old_num_blocks: usize,
    pub new_num_blocks: usize,
}

impl TryFrom<&CompactionResult> for RewrittenChain {
    type Error = InternalError;

    fn try_from(result: &CompactionResult) -> Result<Self, Self::Error> {
        match result {
            CompactionResult::Success {
                old_head,
                new_head,
                old_num_blocks,
                new_num_blocks,
            } => Ok(Self {
                old_block_hash: old_head.clone(),
                new_block_hash: new_head.clone(),
                old_num_blocks: *old_num_blocks,
                new_num_blocks: *new_num_blocks,
            }),
            CompactionResult::NothingToDo => Err(InternalError::new(
                "A compaction without changes has no result",
            )),
        }
    }
}

impl From<RewrittenChain> for CompactionResult {
    fn from(chain: RewrittenChain) -> Self {
        Self::Success {
            old_head: chain.old_block_hash,
            new_head: chain.new_block_hash,
            old_num_blocks: chain.old_num_blocks,
            new_num_blocks: chain.new_num_blocks,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
