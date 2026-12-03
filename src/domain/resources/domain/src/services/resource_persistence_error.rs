// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use event_sourcing::{ConcurrentModificationError, SaveError};
use internal_error::InternalError;

use crate::{ResourceDuplicateError, ResourceDurableStateValidationError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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
