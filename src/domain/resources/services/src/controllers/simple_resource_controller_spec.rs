// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;

use crate::domain::{EventSourcedResource, ResourceSchemaProvider};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names the main lifecycle controller of a resource type whose
/// `SimpleResourceReconciler` the runtime drives through
/// [`crate::SimpleResourceController`]. Implemented by a marker type in the
/// services crate of the resource type.
pub trait SimpleResourceControllerSpec: Send + Sync + 'static {
    type Resource: EventSourcedResource<LifecycleError: Error + Send + Sync + 'static>
        + ResourceSchemaProvider
        + 'static;

    /// Persisted in the controller bookkeeping and used as a metric label:
    /// changing it orphans the bookkeeping of every resource of the type
    const NAME: &'static str;

    /// Bumped when the reconciler's semantics change: resources it finished
    /// with are processed again if a predicate still selects them, such as a
    /// pending deletion; reconciled resources stay quiet
    const REVISION: u32;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
