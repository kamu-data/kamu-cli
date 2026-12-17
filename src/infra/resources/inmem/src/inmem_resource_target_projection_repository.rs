// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use database_common::{TransactionId, TransactionRef};
use dill::*;
use internal_error::InternalError;
use kamu_resources::{ResourceID, ResourceTargetProjectionRepository};

use crate::InMemoryResourceState;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Keeps the targets in the state of the resources, whose searches read them and
/// whose purge drops them
pub struct InMemoryResourceTargetProjectionRepository {
    state: Arc<InMemoryResourceState>,
    transaction_id: Option<TransactionId>,
}

#[component(pub)]
#[interface(dyn ResourceTargetProjectionRepository)]
impl InMemoryResourceTargetProjectionRepository {
    pub fn new(state: Arc<InMemoryResourceState>, transaction_ref: Option<TransactionRef>) -> Self {
        Self {
            state,
            transaction_id: transaction_ref.map(|transaction_ref| transaction_ref.id()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl ResourceTargetProjectionRepository for InMemoryResourceTargetProjectionRepository {
    async fn replace_target(
        &self,
        resource_id: &ResourceID,
        dataset_id: Option<&odf::DatasetID>,
    ) -> Result<(), InternalError> {
        self.state
            .write_target_datasets(self.transaction_id, |targets_by_id| match dataset_id {
                Some(dataset_id) => targets_by_id.put(*resource_id, dataset_id.clone()),
                None => targets_by_id.delete(*resource_id),
            });
        Ok(())
    }

    async fn find_target(
        &self,
        resource_id: &ResourceID,
    ) -> Result<Option<odf::DatasetID>, InternalError> {
        Ok(self.state.read(self.transaction_id, |state| {
            state.target_dataset_id(resource_id).cloned()
        }))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
