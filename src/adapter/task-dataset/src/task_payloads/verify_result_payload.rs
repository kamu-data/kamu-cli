// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_core::VerifiedChain;
use serde::{Deserialize, Serialize};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Result of a successful `Verify` task
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "VerifyResult", rename_all = "camelCase")]
pub struct VerifyResultPayload {
    /// `HEAD` when the verification started: every block up to it was verified
    pub verified_head: odf::Multihash,
    /// Whether transforms were replayed. False for a root, which has none, and
    /// for a derivative whose transform never ran
    pub replayed_transform: bool,
}

impl From<VerifiedChain> for VerifyResultPayload {
    fn from(chain: VerifiedChain) -> Self {
        Self {
            verified_head: chain.head,
            replayed_transform: chain.replayed_transforms,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
