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
use kamu_core::PollingIngestResult;
use serde::{Deserialize, Serialize};

use crate::TaskResultDatasetUpdate;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a `PollingIngest` task committed, as its outcome records it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "PollingIngestResult", rename_all = "camelCase")]
pub struct PollingIngestResultPayload {
    /// `HEAD` before the ingest
    pub old_block_hash: odf::Multihash,
    /// `HEAD` after the ingest
    pub new_block_hash: odf::Multihash,
    pub num_blocks: u64,
    pub num_records: u64,
    /// The watermark of the dataset, when it changed
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_watermark: Option<DateTime<Utc>>,
    /// The source has more data than this iteration fetched
    pub has_more: bool,
}

impl TryFrom<&PollingIngestResult> for PollingIngestResultPayload {
    type Error = InternalError;

    fn try_from(result: &PollingIngestResult) -> Result<Self, Self::Error> {
        match result {
            PollingIngestResult::Updated {
                old_head,
                new_head,
                has_more,
                increment,
                ..
            } => Ok(Self {
                old_block_hash: old_head.clone(),
                new_block_hash: new_head.clone(),
                num_blocks: increment.num_blocks,
                num_records: increment.num_records,
                new_watermark: increment.updated_watermark,
                has_more: *has_more,
            }),
            PollingIngestResult::UpToDate { .. } => Err(InternalError::new(
                "An ingest without changes has no result",
            )),
        }
    }
}

impl From<PollingIngestResultPayload> for TaskResultDatasetUpdate {
    fn from(payload: PollingIngestResultPayload) -> Self {
        Self::Updated {
            old_head: Some(payload.old_block_hash),
            new_head: payload.new_block_hash,
            has_more: payload.has_more,
            increment: odf::dataset::MetadataChainIncrementInterval {
                num_blocks: payload.num_blocks,
                num_records: payload.num_records,
                updated_watermark: payload.new_watermark,
            },
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
