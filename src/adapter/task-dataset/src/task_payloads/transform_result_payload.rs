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
use kamu_core::TransformResult;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use crate::TaskResultDatasetUpdate;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a `Transform` task committed, as its outcome records it
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "TransformResult", rename_all = "camelCase")]
pub struct TransformResultPayload {
    /// `HEAD` before the transform
    pub old_block_hash: odf::Multihash,
    /// `HEAD` after the transform
    pub new_block_hash: odf::Multihash,
    pub num_blocks: u64,
    pub num_records: u64,
    /// Offsets of the appended records, if any
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<odf::metadata::serde::yaml::datasets::OffsetInterval>")]
    pub new_offset_interval: Option<odf::metadata::OffsetInterval>,
    /// The watermark of the dataset, when it changed
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_watermark: Option<DateTime<Utc>>,
}

impl TryFrom<&TransformResult> for TransformResultPayload {
    type Error = InternalError;

    fn try_from(result: &TransformResult) -> Result<Self, Self::Error> {
        match result {
            TransformResult::Updated {
                old_head,
                new_head,
                new_offset_interval,
                increment,
            } => Ok(Self {
                old_block_hash: old_head.clone(),
                new_block_hash: new_head.clone(),
                num_blocks: increment.num_blocks,
                num_records: increment.num_records,
                new_offset_interval: new_offset_interval.clone(),
                new_watermark: increment.updated_watermark,
            }),
            TransformResult::UpToDate => Err(InternalError::new(
                "A transform without changes has no result",
            )),
        }
    }
}

impl From<TransformResultPayload> for TaskResultDatasetUpdate {
    fn from(payload: TransformResultPayload) -> Self {
        Self::Updated {
            old_head: Some(payload.old_block_hash),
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
