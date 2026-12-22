// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_accounts::Principal;
use kamu_datasets::{
    DatasetOperation,
    DatasetOperationGuard,
    DatasetOperationRequest,
    DatasetPermissionError,
    DatasetRegistry,
    DatasetRegistryExt,
    ResolvedDataset,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A job's target dataset, as seen through the registry of the current
/// transaction. A job builds one in each transaction and re-resolves its
/// target there, so a dataset deleted since the previous one is not found
pub(crate) struct JobTarget<'a> {
    dataset_registry: &'a dyn DatasetRegistry,
    handle: &'a odf::DatasetHandle,
}

impl<'a> JobTarget<'a> {
    pub(crate) fn new(
        dataset_registry: &'a dyn DatasetRegistry,
        handle: &'a odf::DatasetHandle,
    ) -> Self {
        Self {
            dataset_registry,
            handle,
        }
    }

    /// Resolves the target by its ID in the current transaction
    pub(crate) async fn resolve<E>(&self) -> Result<ResolvedDataset, E>
    where
        E: From<odf::DatasetNotFoundError> + From<InternalError>,
    {
        let target_ref = self.handle.did.as_local_ref();
        self.dataset_registry
            .try_get_dataset_by_ref(&target_ref)
            .await?
            .ok_or_else(|| odf::DatasetNotFoundError::new(target_ref).into())
    }

    /// Checks that the principal may run `operation` on the target, then
    /// resolves the target in the current transaction
    pub(crate) async fn authorize_and_resolve<E>(
        &self,
        dataset_operation_guard: &dyn DatasetOperationGuard,
        principal: &Principal,
        operation: DatasetOperation,
    ) -> Result<ResolvedDataset, E>
    where
        E: From<DatasetPermissionError> + From<odf::DatasetNotFoundError> + From<InternalError>,
    {
        dataset_operation_guard
            .check_operation(
                principal,
                &DatasetOperationRequest::new(self.handle.clone(), operation),
            )
            .await?;
        self.resolve::<E>().await
    }

    /// Moves the target's `HEAD` from `old_head` to `new_head` in the current
    /// transaction, re-resolving the target first: the blocks were written with
    /// no transaction open, and the dataset may have been deleted meanwhile.
    /// Without `old_head`, `HEAD` must not exist yet
    pub(crate) async fn commit_head<E>(
        &self,
        old_head: Option<&odf::Multihash>,
        new_head: &odf::Multihash,
    ) -> Result<(), E>
    where
        E: From<odf::DatasetNotFoundError>
            + From<odf::dataset::SetChainRefError>
            + From<InternalError>,
    {
        let dataset = self.resolve::<E>().await?;
        dataset
            .as_metadata_chain()
            .set_ref(
                &odf::BlockRef::Head,
                old_head,
                new_head,
                odf::dataset::SetRefOpts {
                    validate_block_present: true,
                },
            )
            .await?;
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
