// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;
use std::future::Future;

use internal_error::{ErrorIntoInternal, InternalError};

use crate::domain::{EventSourcedResource, ResourceID, ResourceLifecycleTransitionError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Repeats work on a resource that another writer interrupted
pub struct ConflictRetry;

impl ConflictRetry {
    /// Interruptions in a row before `run` gives up
    const MAX_ATTEMPTS: usize = 10;

    /// Runs `process` until no other writer interrupts it. Each time it reads
    /// the resource anew, so another writer's change is never overwritten
    pub async fn run<T, F, Fut>(id: &ResourceID, mut process: F) -> Result<T, InternalError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, ResourceProcessingError>>,
    {
        for _ in 0..Self::MAX_ATTEMPTS {
            match process().await {
                Ok(result) => return Ok(result),
                Err(ResourceProcessingError::Interrupted) => {}
                Err(ResourceProcessingError::Internal(err)) => return Err(err),
            }
        }
        Err(InternalError::new(format!(
            "Resource {id} changed during each of {} attempts to process it",
            Self::MAX_ATTEMPTS
        )))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum ResourceProcessingError {
    /// Another writer changed the resource meanwhile: [`ConflictRetry`]
    /// processes it again, from its current state
    #[error("Resource changed concurrently")]
    Interrupted,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl<R> From<ResourceLifecycleTransitionError<R>> for ResourceProcessingError
where
    R: EventSourcedResource + 'static,
    R::LifecycleError: Error + Send + Sync + 'static,
{
    fn from(err: ResourceLifecycleTransitionError<R>) -> Self {
        use ResourceLifecycleTransitionError as E;
        match err {
            E::ConcurrentModification(_) => Self::Interrupted,
            E::LoadFailed(_) | E::Lifecycle(_) | E::Internal(_) => Self::Internal(err.int_err()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
