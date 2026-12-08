// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;

use crate::ResourceID;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The main lifecycle controller of a resource type. It is called for each
/// lifecycle message naming a resource of its type, and at startup for each
/// resource left unsettled.
#[async_trait::async_trait]
pub trait ResourceController: Send + Sync {
    /// Does the next step for one resource, composing lifecycle transitions in
    /// short transactions it opens itself. Idempotent: it reads the current
    /// state and does nothing when nothing is due, so a second call, a call
    /// for an outdated message, or a call after a crash is safe.
    ///
    /// A problem of the resource itself is recorded in its status and is not
    /// an error: an error stops the delivery of messages to the controller.
    async fn process(&self, id: &ResourceID) -> Result<(), InternalError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
