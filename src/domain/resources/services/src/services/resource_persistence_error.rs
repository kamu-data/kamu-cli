// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use event_sourcing::{ConcurrentModificationError, SaveError};
use internal_error::{ErrorIntoInternal, InternalError};

use crate::domain::{
    ApplyResourceUseCaseError,
    EventSourcedResource,
    ResourceConditionUpdateError,
    ResourceDuplicateError,
    ResourceDurableStateValidationError,
    ResourceLifecycleTransitionError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why `ResourcePersistenceService` could not commit a resource
#[derive(thiserror::Error, Debug)]
pub enum ResourcePersistenceError {
    #[error(transparent)]
    Duplicate(ResourceDuplicateError),

    #[error(transparent)]
    ConcurrentModification(ConcurrentModificationError),

    #[error(transparent)]
    InvalidDurableState(ResourceDurableStateValidationError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl From<SaveError> for ResourcePersistenceError {
    fn from(err: SaveError) -> Self {
        match err {
            SaveError::ConcurrentModification(err) => Self::ConcurrentModification(err),
            SaveError::Internal(err) => Self::Internal(err),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl<R> From<ResourcePersistenceError> for ApplyResourceUseCaseError<R>
where
    R: EventSourcedResource,
{
    fn from(err: ResourcePersistenceError) -> Self {
        match err {
            ResourcePersistenceError::ConcurrentModification(err) => {
                Self::ConcurrentModification(err)
            }
            ResourcePersistenceError::Duplicate(err) => Self::Internal(err.int_err()),
            ResourcePersistenceError::InvalidDurableState(err) => Self::Internal(err.int_err()),
            ResourcePersistenceError::Internal(err) => Self::Internal(err),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl<R: EventSourcedResource> From<ResourcePersistenceError>
    for ResourceLifecycleTransitionError<R>
{
    fn from(err: ResourcePersistenceError) -> Self {
        match err {
            ResourcePersistenceError::Duplicate(err) => Self::Internal(
                err.int_err()
                    .with_context("Unexpected duplicate resource state in a lifecycle transition"),
            ),
            ResourcePersistenceError::ConcurrentModification(err) => {
                Self::ConcurrentModification(err)
            }
            ResourcePersistenceError::InvalidDurableState(err) => Self::Internal(err.int_err()),
            ResourcePersistenceError::Internal(err) => Self::Internal(err),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl<R: EventSourcedResource> From<ResourcePersistenceError> for ResourceConditionUpdateError<R> {
    fn from(err: ResourcePersistenceError) -> Self {
        match err {
            ResourcePersistenceError::Duplicate(err) => Self::Internal(
                err.int_err()
                    .with_context("Unexpected duplicate resource state in a condition update"),
            ),
            ResourcePersistenceError::ConcurrentModification(err) => {
                Self::ConcurrentModification(err)
            }
            ResourcePersistenceError::InvalidDurableState(err) => Self::Internal(err.int_err()),
            ResourcePersistenceError::Internal(err) => Self::Internal(err),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
