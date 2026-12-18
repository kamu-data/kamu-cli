// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use event_sourcing::ConcurrentModificationError;
use internal_error::InternalError;

use crate::{EventSourcedResource, ResourceLoadError, StatusConflictOf};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum ResourceLifecycleTransitionError<R: EventSourcedResource> {
    #[error(transparent)]
    LoadFailed(#[from] ResourceLoadError<R::ResourceState>),

    /// Another writer changed the resource since the caller read it: its
    /// deletion was requested, its generation or its status changed, or a
    /// save landed between this transition's load and save
    #[error(transparent)]
    ConcurrentModification(ConcurrentModificationError),

    #[error(transparent)]
    Lifecycle(R::LifecycleError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl<R: EventSourcedResource> ResourceLifecycleTransitionError<R> {
    /// A refused transition; a status conflict is a concurrent modification
    pub fn from_lifecycle_error(err: R::LifecycleError) -> Self {
        match err.as_status_conflict() {
            Some(_) => Self::ConcurrentModification(ConcurrentModificationError {}),
            None => Self::Lifecycle(err),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
