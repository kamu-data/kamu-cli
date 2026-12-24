// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use nutype::nutype;
use uuid::Uuid;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Identifies one claim of a queue entry, and so one execution attempt.
/// Every write of the execution proves the claim by it
#[nutype(derive(Debug, Display, AsRef, Clone, Copy, PartialEq, Eq, Hash))]
pub struct ClaimToken(Uuid);

impl ClaimToken {
    pub fn new_random() -> Self {
        Self::new(Uuid::new_v4())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
