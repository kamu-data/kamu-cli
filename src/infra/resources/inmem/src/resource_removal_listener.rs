// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_resources::ResourceID;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An in-memory repository that keeps rows by resource, standing in for the
/// foreign key with `ON DELETE CASCADE` of its table. `InMemoryResourceRepository`
/// calls every registered one when it purges resources, in its transaction
#[async_trait::async_trait]
pub trait ResourceRemovalListener: Send + Sync {
    async fn on_resources_removed(&self, ids: &[ResourceID]) -> Result<(), InternalError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
