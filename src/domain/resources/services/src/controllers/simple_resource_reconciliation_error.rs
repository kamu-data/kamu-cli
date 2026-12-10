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

use crate::domain::{EventSourcedResource, ResourceLifecycleTransitionError, ResourceLoadError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why recording a reconciliation failed. A failed `reconcile` is an outcome,
/// recorded in the status, not this error
#[derive(thiserror::Error, Debug)]
pub(crate) enum SimpleResourceReconciliationError<R: EventSourcedResource> {
    #[error(transparent)]
    LoadFailed(#[from] ResourceLoadError<R::ResourceState>),

    #[error(transparent)]
    ConcurrentModification(ConcurrentModificationError),

    #[error(transparent)]
    Internal(#[from] InternalError),

    #[error(transparent)]
    Lifecycle(R::LifecycleError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl<R> From<ResourceLifecycleTransitionError<R>> for SimpleResourceReconciliationError<R>
where
    R: EventSourcedResource,
{
    fn from(err: ResourceLifecycleTransitionError<R>) -> Self {
        use ResourceLifecycleTransitionError as E;

        match err {
            E::LoadFailed(err) => Self::LoadFailed(err),
            E::ConcurrentModification(err) => Self::ConcurrentModification(err),
            E::Lifecycle(err) => Self::Lifecycle(err),
            E::Internal(err) => Self::Internal(err),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
