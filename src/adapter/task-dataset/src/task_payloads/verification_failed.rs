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

/// The dataset is inconsistent, so verifying it again finds the same problem
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct VerificationFailed {
    pub problem: VerificationProblem,
    /// The block that has the problem
    pub block_hash: odf::Multihash,
}

impl TaskErrorPayload for VerificationFailed {
    const KIND: &'static str = "VerificationFailed";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::EnumIter)]
pub enum VerificationProblem {
    /// The dataset does not store the block
    BlockNotFound,
    /// The block has a version that the node does not support
    BlockVersion,
    /// The block cannot be read, or may not follow the one before it
    BlockMalformed,
    /// The data file of the block is missing, or is not the one it describes
    DataDoesNotMatchMetadata,
    /// The checkpoint of the block is missing, or is not the one it describes
    CheckpointDoesNotMatchMetadata,
    /// Replaying the transform gives another result than the block records
    TransformNotReproducible,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
