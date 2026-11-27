// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;

use database_common::BatchLookup;
use internal_error::{ErrorIntoInternal, InternalError};
use thiserror::Error;

use crate::{
    DatasetEntriesResolution,
    DatasetEntry,
    DatasetEntryStream,
    GetDatasetEntryByNameError,
    GetDatasetEntryError,
    GetMultipleDatasetEntriesError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait DatasetEntryService: Sync + Send {
    fn all_entries(&self) -> DatasetEntryStream<'_>;

    fn entries_owned_by(&self, owner_id: &odf::AccountID) -> DatasetEntryStream<'_>;

    async fn get_entry(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<DatasetEntry, GetDatasetEntryError>;

    async fn get_multiple_entries(
        &self,
        dataset_ids: &[Cow<odf::DatasetID>],
    ) -> Result<DatasetEntriesResolution, GetMultipleDatasetEntriesError>;

    async fn get_dataset_entries_by_owner_and_name(
        &self,
        owner_id_dataset_name_pairs: &[&(odf::AccountID, odf::DatasetName)],
    ) -> Result<
        BatchLookup<DatasetEntry, (odf::AccountID, odf::DatasetName), GetDatasetEntryByNameError>,
        InternalError,
    >;

    /// Resolves an ODF dataset reference to the handle task specs store.
    ///
    /// The dataset is looked up by the strongest field the reference gives:
    /// the resource ID, then the DID, then the account and name. A reference
    /// whose other fields disagree with that dataset names no dataset. A name
    /// without an account is looked up in `bare_name_account`; no caller
    /// identity is consulted. Access is not checked: callers check the
    /// permission they need.
    ///
    /// Returns `None` when no dataset matches, and for a dataset whose owner
    /// account is already deleted.
    async fn resolve_dataset_handle(
        &self,
        dataset_ref: &odf::metadata::datasets::DatasetRef,
        bare_name_account: Option<&odf::AccountName>,
    ) -> Result<Option<odf::metadata::datasets::DatasetHandle>, ResolveDatasetHandleError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait DatasetEntryServiceExt: Sync + Send {
    async fn get_owned_dataset_ids(
        &self,
        owner_id: &odf::AccountID,
    ) -> Result<Vec<odf::DatasetID>, GetOwnedDatasetIdsError>;

    async fn is_dataset_owned_by(
        &self,
        dataset_id: &odf::DatasetID,
        account_id: &odf::AccountID,
    ) -> Result<bool, IsDatasetOwnedByError>;
}

#[async_trait::async_trait]
impl<T> DatasetEntryServiceExt for T
where
    T: DatasetEntryService,
    T: ?Sized,
{
    async fn get_owned_dataset_ids(
        &self,
        owner_id: &odf::AccountID,
    ) -> Result<Vec<odf::DatasetID>, GetOwnedDatasetIdsError> {
        use futures::TryStreamExt;

        let owned_dataset_ids = self
            .entries_owned_by(owner_id)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .map(|dataset_entry| dataset_entry.handle.did)
            .collect::<Vec<_>>();

        Ok(owned_dataset_ids)
    }

    async fn is_dataset_owned_by(
        &self,
        dataset_did: &odf::meta::datasets::DatasetDid,
        account_did: &odf::meta::auth::AccountDid,
    ) -> Result<bool, IsDatasetOwnedByError> {
        match self.get_entry(dataset_did).await {
            Ok(entry) => Ok(entry.handle.account.did == *account_did),
            Err(err) => match err {
                GetDatasetEntryError::NotFound(_) => Ok(false),
                unexpected_error @ GetDatasetEntryError::Internal(_) => {
                    Err(unexpected_error.int_err().into())
                }
            },
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum ListDatasetEntriesError {
    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
pub enum GetOwnedDatasetIdsError {
    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
pub enum IsDatasetOwnedByError {
    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
pub enum ResolveDatasetHandleError {
    #[error(transparent)]
    InvalidRef(#[from] InvalidDatasetRefError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

/// The reference cannot name a dataset whatever datasets exist
#[derive(Error, Debug)]
#[error("Invalid dataset reference: {reason}")]
pub struct InvalidDatasetRefError {
    pub reason: &'static str,
}

impl InvalidDatasetRefError {
    pub fn no_id_did_or_name() -> Self {
        Self {
            reason: "it has no ID, DID or name",
        }
    }

    pub fn account_has_no_did_or_name() -> Self {
        Self {
            reason: "its account has no DID or name",
        }
    }

    pub fn name_without_account() -> Self {
        Self {
            reason: "it names a dataset without an account",
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
