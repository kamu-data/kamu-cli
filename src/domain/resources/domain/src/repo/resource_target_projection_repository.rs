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

/// Maintains the rebuildable `resource_target_datasets_projection` index of the
/// datasets resources work on
/// ([`crate::DeclarativeResource::TARGET_DATASET_ID`]). Entries are updated in
/// the same transactional scope as resource snapshots.
#[async_trait::async_trait]
pub trait ResourceTargetProjectionRepository: Send + Sync {
    /// Replaces the dataset recorded for `resource_id`, which may have none.
    async fn replace_target(
        &self,
        resource_id: &ResourceID,
        dataset_id: Option<&odf::DatasetID>,
    ) -> Result<(), InternalError>;

    /// Returns the recorded dataset. Read by the repository tests, as the only
    /// view of the index that shows its cascade on a purge.
    async fn find_target(
        &self,
        resource_id: &ResourceID,
    ) -> Result<Option<odf::DatasetID>, InternalError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
