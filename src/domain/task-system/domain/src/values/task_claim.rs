// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};

use crate::{ClaimToken, WorkerId};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A worker is running the entry's task right now
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskClaim {
    pub claim_token: ClaimToken,
    pub worker_id: WorkerId,
    pub claimed_at: DateTime<Utc>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
