// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::component;
use internal_error::*;
use kamu_accounts::{AccountHandle, Principal};
use kamu_datasets::{
    CreateDatasetError,
    CreateDatasetFromSnapshotError,
    DatasetLifecycleMessage,
    DatasetNameTooLongError,
    DatasetReferenceCASError,
    MESSAGE_PRODUCER_KAMU_DATASET_SERVICE,
    ResolvedDataset,
};
use messaging_outbox::{Outbox, OutboxExt};
use thiserror::Error;
use time_source::SystemTimeSource;

use crate::{CreateDatasetEntryError, DatasetEntryWriter};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component(pub)]
pub struct CreateDatasetUseCaseHelper {
    dataset_entry_writer: Arc<dyn DatasetEntryWriter>,
    dataset_storage_unit_writer: Arc<dyn odf::DatasetStorageUnitWriter>,
    time_source: Arc<dyn SystemTimeSource>,
    outbox: Arc<dyn Outbox>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl CreateDatasetUseCaseHelper {
    /// The account that will own a dataset the principal creates
    pub fn principal_owner_account(
        principal: &Principal,
    ) -> Result<&AccountHandle, odf::AccessError> {
        match principal {
            Principal::User(account) => Ok(account),
            Principal::Node => Err(odf::AccessError::Unauthorized(
                "The node has no account to own a dataset".into(),
            )),
            Principal::Anonymous => {
                panic!("Anonymous account cannot create dataset");
            }
        }
    }

    /// Given a raw alias under which user wants to create a dataset and user's
    /// credentials determine the target account under which dataset will be
    /// created and whether user has permissions to do so
    pub fn resolve_target_account(
        &self,
        raw_alias: &odf::DatasetAlias,
        subject: &AccountHandle,
    ) -> Result<odf::ResourceOwnerHandle, CreateDatasetError> {
        if let Some(account_name) = &raw_alias.account_name
            && *account_name != subject.name
        {
            // Creating dataset for account different that the subject
            // TODO: check organization permissions
            //
            // See: https://github.com/kamu-data/kamu-node/issues/233
            return Err(odf::AccessError::Unauthorized(
                format!("Cannot create a dataset in account {account_name}").into(),
            )
            .into());
        }
        Ok(subject.clone())
    }

    /// Returns the handle with the resource ID the entry has, which differs from
    /// the given one when the dataset already had an entry
    pub async fn create_dataset_entry(
        &self,
        handle: odf::DatasetHandle,
    ) -> Result<odf::DatasetHandle, CreateDatasetError> {
        DatasetNameTooLongError::check(&handle.name)?;

        let id = self
            .dataset_entry_writer
            .create_entry(&handle)
            .await
            .map_err(|e| match e {
                CreateDatasetEntryError::Internal(e) => CreateDatasetError::Internal(e),
                CreateDatasetEntryError::DuplicateId(e) => {
                    CreateDatasetError::Internal(e.int_err())
                }
                CreateDatasetEntryError::NameCollision(e) => CreateDatasetError::NameCollision(e),
            })?;

        Ok(odf::DatasetHandle { id, ..handle })
    }

    pub async fn store_dataset(
        &self,
        alias: &odf::DatasetAliasResolved,
        seed_block: odf::MetadataBlockTyped<odf::metadata::Seed>,
        opts: odf::dataset::StoreDatasetOpts,
    ) -> Result<odf::dataset::StoreDatasetResult, CreateDatasetError> {
        let store_result = self
            .dataset_storage_unit_writer
            .store_dataset(seed_block, opts)
            .await
            .map_err(|e| match e {
                odf::dataset::StoreDatasetError::RefCollision(e) => {
                    CreateDatasetError::RefCollision(e)
                }
                odf::dataset::StoreDatasetError::Internal(e) => CreateDatasetError::Internal(e),
            })?;

        // Write dataset alias file immediately. Even if creation transaction fails,
        // the dataset is still invisible without HEAD reference present in storage.
        odf::dataset::write_dataset_alias(store_result.dataset.as_ref(), &alias.as_input()).await?;

        Ok(store_result)
    }

    pub async fn notify_dataset_created(
        &self,
        handle: &odf::DatasetHandle,
        visibility: odf::DatasetVisibility,
    ) -> Result<(), InternalError> {
        self.outbox
            .post_message(
                MESSAGE_PRODUCER_KAMU_DATASET_SERVICE,
                DatasetLifecycleMessage::created(
                    self.time_source.now(),
                    handle.did.clone(),
                    handle.account.did.clone(),
                    visibility,
                    handle.name.clone(),
                ),
            )
            .await
    }

    /// Sets the first `HEAD` of a dataset; fails with a CAS error if the
    /// dataset already has one
    pub async fn set_created_head(
        &self,
        dataset: ResolvedDataset,
        initial_head: &odf::Multihash,
    ) -> Result<(), CreateDatasetError> {
        dataset
            .as_metadata_chain()
            .set_ref(
                &odf::BlockRef::Head,
                None,
                initial_head,
                odf::dataset::SetRefOpts {
                    validate_block_present: true,
                },
            )
            .await
            .map_err(|e| match e {
                odf::dataset::SetChainRefError::CASFailed(e) => {
                    CreateDatasetError::CASFailed(Box::new(DatasetReferenceCASError {
                        dataset_id: dataset.get_id().clone(),
                        block_ref: e.reference,
                        expected_prev_block_hash: e.expected,
                        actual_prev_block_hash: e.actual,
                    }))
                }
                odf::dataset::SetChainRefError::Internal(e) => CreateDatasetError::Internal(e),
                odf::dataset::SetChainRefError::BlockNotFound(_)
                | odf::dataset::SetChainRefError::Access(_) => {
                    CreateDatasetError::Internal(e.int_err())
                }
            })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum ValidateCanonicalDatasetAliasAccountNameError {
    #[error(transparent)]
    Access(
        #[from]
        #[backtrace]
        odf::AccessError,
    ),
}

impl From<ValidateCanonicalDatasetAliasAccountNameError> for CreateDatasetError {
    fn from(v: ValidateCanonicalDatasetAliasAccountNameError) -> CreateDatasetError {
        match v {
            ValidateCanonicalDatasetAliasAccountNameError::Access(e) => {
                CreateDatasetError::Access(e)
            }
        }
    }
}

impl From<ValidateCanonicalDatasetAliasAccountNameError> for CreateDatasetFromSnapshotError {
    fn from(v: ValidateCanonicalDatasetAliasAccountNameError) -> CreateDatasetFromSnapshotError {
        match v {
            ValidateCanonicalDatasetAliasAccountNameError::Access(e) => {
                CreateDatasetFromSnapshotError::Access(e)
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
