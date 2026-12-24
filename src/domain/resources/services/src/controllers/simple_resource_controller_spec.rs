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
/// `SimpleResourceReconciler` runs through [`crate::SimpleResourceController`],
/// an outbox consumer. Implemented by a marker type in the
/// services crate of the resource type.
pub trait SimpleResourceControllerSpec: Send + Sync + 'static {
    type Resource: EventSourcedResource<LifecycleError: Error + Send + Sync + 'static>
        + ResourceSchemaProvider
        + 'static;

    /// The name of its outbox consumer and of its startup job: changing it
    /// restarts the consumer at the newest message
    const NAME: &'static str;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
