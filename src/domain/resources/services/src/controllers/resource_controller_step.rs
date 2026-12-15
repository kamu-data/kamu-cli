// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::future::Future;

use internal_error::InternalError;

use crate::domain::ResourceID;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a step of a controller left for the resource
pub enum ResourceControllerStep {
    /// Nothing more is due until the resource changes
    Done,
    /// Another writer changed the resource during the step, which is to be
    /// done again on the current state
    Interrupted,
}

impl ResourceControllerStep {
    /// Steps another writer may interrupt in a row before `run` gives up
    const MAX_ATTEMPTS: usize = 10;

    /// Runs `step` until it is done. Each attempt reads the resource anew, so
    /// another writer's change is never overwritten
    pub async fn run<F, Fut>(id: &ResourceID, mut step: F) -> Result<(), InternalError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<Self, InternalError>>,
    {
        for _ in 0..Self::MAX_ATTEMPTS {
            match step().await? {
                Self::Done => return Ok(()),
                Self::Interrupted => {}
            }
        }
        InternalError::bail(format!(
            "Resource {id} changed during each of {} attempts to process it",
            Self::MAX_ATTEMPTS
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
