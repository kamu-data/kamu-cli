// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use internal_error::InternalError;
use kamu_core::SyncResult;
use serde::{Deserialize, Serialize};

use crate::TaskResultDatasetUpdate;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a sync task committed, as its outcome records it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "SyncResult", rename_all = "camelCase")]
pub struct SyncResultPayload {
    /// `HEAD` of the destination before the sync. None for a destination
    /// without one
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_block_hash: Option<odf::Multihash>,
    /// `HEAD` of the destination after the sync
    pub new_block_hash: odf::Multihash,
    pub num_blocks: u64,
    /// Records between the old and the new head; all records of the new
    /// history when it does not extend the old one
    pub num_records: u64,
    /// The watermark of the dataset, when it changed
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_watermark: Option<DateTime<Utc>>,
}

impl SyncResultPayload {
    /// The `kind` it is stored with
    pub const KIND: &'static str = "SyncResult";
}

impl TryFrom<&SyncResult> for SyncResultPayload {
    type Error = InternalError;

    fn try_from(result: &SyncResult) -> Result<Self, Self::Error> {
        match result {
            SyncResult::Updated {
                old_head,
                new_head,
                num_blocks,
                increment,
            } => Ok(Self {
                old_block_hash: old_head.clone(),
                new_block_hash: new_head.clone(),
                num_blocks: *num_blocks,
                num_records: increment.num_records,
                new_watermark: increment.updated_watermark,
            }),
            SyncResult::UpToDate => Err(InternalError::new("A sync without changes has no result")),
        }
    }
}

impl From<SyncResultPayload> for TaskResultDatasetUpdate {
    fn from(payload: SyncResultPayload) -> Self {
        Self::Updated {
            old_head: payload.old_block_hash,
            new_head: payload.new_block_hash,
            has_more: false,
            increment: odf::dataset::MetadataChainIncrementInterval {
                num_blocks: payload.num_blocks,
                num_records: payload.num_records,
                updated_watermark: payload.new_watermark,
            },
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
