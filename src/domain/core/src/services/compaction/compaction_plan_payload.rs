// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};

use crate::CompactionPlan;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Stored form of the plan of a compaction or a reset to metadata, which shows
/// what the job started from and how far it shortens the chain.
///
/// Planning again at the same head gives the same plan, so it is never turned
/// back into one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "CompactionPlan", rename_all = "camelCase")]
pub struct CompactionPlanPayload {
    pub dataset_id: odf::DatasetID,
    /// Head of the dataset the plan is based on
    pub old_block_hash: odf::Multihash,
    pub old_num_blocks: usize,
    /// The same as `old_num_blocks` when there is nothing to do
    pub new_num_blocks: usize,
}

impl CompactionPlanPayload {
    pub fn from_plan(dataset_id: odf::DatasetID, plan: &CompactionPlan) -> Self {
        Self {
            dataset_id,
            old_block_hash: plan.old_head.clone(),
            old_num_blocks: plan.old_num_blocks,
            new_num_blocks: plan.new_num_blocks(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
