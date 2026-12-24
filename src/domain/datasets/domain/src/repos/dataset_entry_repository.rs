// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use database_common::PaginationOpts;
use internal_error::InternalError;
use thiserror::Error;

use crate::DatasetEntry;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg_attr(any(feature = "testing", test), mockall::automock)]
#[async_trait::async_trait]
pub trait DatasetEntryRepository: Send + Sync {
    async fn dataset_entries_count(&self) -> Result<usize, DatasetEntriesCountError>;

    async fn dataset_entries_count_by_owner_id(
        &self,
        owner_id: &odf::AccountID,
    ) -> Result<usize, InternalError>;

    async fn get_dataset_entries<'a>(
        &'a self,
        pagination: PaginationOpts,
    ) -> DatasetEntryStream<'a>;

    async fn get_dataset_entries_by_owner_id<'a>(
        &'a self,
        owner_id: &odf::AccountID,
        pagination: PaginationOpts,
    ) -> DatasetEntryStream<'a>;

    async fn get_dataset_entry(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<DatasetEntry, GetDatasetEntryError>;

    async fn get_multiple_dataset_entries<'a>(
        &'a self,
        dataset_ids: &[Cow<'a, odf::DatasetID>],
    ) -> Result<DatasetEntriesResolution, GetMultipleDatasetEntriesError>;

    /// Entry the alias names, matched as in
    /// [`Self::get_dataset_entries_by_aliases`]
    async fn get_dataset_entry_by_alias(
        &self,
        dataset_alias: &odf::DatasetAliasResolved,
    ) -> Result<DatasetEntry, GetDatasetEntryByNameError> {
        self.get_dataset_entries_by_aliases(&[dataset_alias])
            .await?
            .pop()
            .ok_or_else(|| DatasetEntryByNameNotFoundError::new(dataset_alias.clone()).into())
    }

    /// Entries found by the aliases, each returned once. Account and dataset
    /// names match case-insensitively; aliases that match no entry are skipped
    async fn get_dataset_entries_by_aliases<'a>(
        &self,
        dataset_aliases: &'a [&'a odf::DatasetAliasResolved],
    ) -> Result<Vec<DatasetEntry>, GetDatasetEntriesByNameError>;

    async fn save_dataset_entry(
        &self,
        dataset_entry: &DatasetEntry,
    ) -> Result<(), SaveDatasetEntryError>;

    async fn update_dataset_entry_name(
        &self,
        dataset_handle: &odf::DatasetHandle,
        new_name: &odf::DatasetName,
    ) -> Result<(), UpdateDatasetEntryNameError>;

    async fn delete_dataset_entry(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<(), DeleteEntryDatasetError>;

    async fn delete_dataset_entries<'a>(
        &self,
        dataset_ids: &[Cow<'a, odf::DatasetID>],
    ) -> Result<DatasetEntriesDeletionResult, DeleteDatasetEntriesError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type DatasetEntryStream<'a> = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = Result<DatasetEntry, InternalError>> + Send + 'a>,
>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default, Debug, Eq, PartialEq)]
pub struct DatasetEntriesResolution {
    pub resolved_entries: Vec<DatasetEntry>,
    pub unresolved_entries: Vec<odf::DatasetID>,
}

impl DatasetEntriesResolution {
    pub fn resolved_entries_owner_ids(&self) -> HashSet<odf::AccountID> {
        self.resolved_entries
            .iter()
            .fold(HashSet::new(), |mut acc, entry| {
                acc.insert(entry.handle.account.did.cheap_clone());
                acc
            })
    }

    pub fn into_resolution_map(self) -> HashMap<odf::DatasetID, Option<DatasetEntry>> {
        let mut map =
            HashMap::with_capacity(self.resolved_entries.len() + self.unresolved_entries.len());
        for entry in self.resolved_entries {
            let has_no_duplicate = map
                .insert(entry.handle.did.cheap_clone(), Some(entry))
                .is_none();
            debug_assert!(has_no_duplicate);
        }
        for dataset_id in self.unresolved_entries {
            let has_no_duplicate = map.insert(dataset_id, None).is_none();
            debug_assert!(has_no_duplicate);
        }
        map
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default, Debug, Eq, PartialEq)]
pub struct DatasetEntriesDeletionResult {
    pub deleted_dataset_ids: Vec<odf::DatasetID>,
    pub missing_dataset_ids: Vec<odf::DatasetID>,
}

impl DatasetEntriesDeletionResult {
    pub fn from_deleted_dataset_ids(
        requested_dataset_ids: &[Cow<'_, odf::DatasetID>],
        deleted_dataset_ids: Vec<odf::DatasetID>,
    ) -> Self {
        let deleted_dataset_id_set: HashSet<_> = deleted_dataset_ids.into_iter().collect();

        let mut seen_dataset_ids = HashSet::with_capacity(requested_dataset_ids.len());
        let mut ordered_deleted_dataset_ids = Vec::new();
        let mut missing_dataset_ids = Vec::new();

        for dataset_id in requested_dataset_ids {
            if !seen_dataset_ids.insert(dataset_id.as_ref().clone()) {
                continue;
            }

            if deleted_dataset_id_set.contains(dataset_id.as_ref()) {
                ordered_deleted_dataset_ids.push(dataset_id.as_ref().clone());
            } else {
                missing_dataset_ids.push(dataset_id.as_ref().clone());
            }
        }

        Self {
            deleted_dataset_ids: ordered_deleted_dataset_ids,
            missing_dataset_ids,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum DatasetEntriesCountError {
    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum GetDatasetEntryError {
    #[error(transparent)]
    NotFound(#[from] DatasetEntryNotFoundError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
pub enum GetMultipleDatasetEntriesError {
    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
#[error("Dataset entry with dataset_id '{dataset_id}' not found")]
pub struct DatasetEntryNotFoundError {
    pub dataset_id: odf::DatasetID,
}

impl DatasetEntryNotFoundError {
    pub fn new(dataset_id: odf::DatasetID) -> Self {
        Self { dataset_id }
    }
}

impl From<DatasetEntryNotFoundError> for odf::DatasetNotFoundError {
    fn from(e: DatasetEntryNotFoundError) -> Self {
        Self::new(e.dataset_id.into())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum GetDatasetEntryByNameError {
    #[error(transparent)]
    NotFound(#[from] DatasetEntryByNameNotFoundError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl From<GetDatasetEntriesByNameError> for GetDatasetEntryByNameError {
    fn from(e: GetDatasetEntriesByNameError) -> Self {
        match e {
            GetDatasetEntriesByNameError::Internal(e) => Self::Internal(e),
        }
    }
}

#[derive(Error, Debug)]
#[error("Dataset entry '{alias}' not found")]
pub struct DatasetEntryByNameNotFoundError {
    pub alias: odf::DatasetAliasResolved,
}

impl DatasetEntryByNameNotFoundError {
    pub fn new(alias: odf::DatasetAliasResolved) -> Self {
        Self { alias }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum GetDatasetEntriesByNameError {
    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum SaveDatasetEntryError {
    #[error(transparent)]
    Duplicate(#[from] SaveDatasetEntryErrorDuplicate),

    #[error(transparent)]
    NameCollision(#[from] DatasetEntryNameCollisionError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
#[error("Dataset entry with dataset_id '{dataset_id}' already exists")]
pub struct SaveDatasetEntryErrorDuplicate {
    pub dataset_id: odf::DatasetID,
}

impl SaveDatasetEntryErrorDuplicate {
    pub fn new(dataset_id: odf::DatasetID) -> Self {
        Self { dataset_id }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum UpdateDatasetEntryNameError {
    #[error(transparent)]
    NotFound(#[from] DatasetEntryNotFoundError),

    #[error(transparent)]
    NameCollision(#[from] DatasetEntryNameCollisionError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

#[derive(Error, Debug)]
#[error("Dataset entry '{}/{dataset_name}' already exists", account.name)]
pub struct DatasetEntryNameCollisionError {
    pub account: odf::ResourceOwnerHandle,
    pub dataset_name: odf::DatasetName,
}

impl DatasetEntryNameCollisionError {
    pub fn new(account: odf::ResourceOwnerHandle, dataset_name: odf::DatasetName) -> Self {
        Self {
            account,
            dataset_name,
        }
    }

    pub fn colliding_alias(&self) -> odf::DatasetAliasResolved {
        odf::DatasetAliasResolved::new(self.account.name.clone(), self.dataset_name.clone())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum DeleteEntryDatasetError {
    #[error(transparent)]
    NotFound(#[from] DatasetEntryNotFoundError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum DeleteDatasetEntriesError {
    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait DatasetEntryRemovalListener: Send + Sync {
    async fn on_dataset_entry_removed(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<(), InternalError>;

    async fn on_dataset_entries_removed(
        &self,
        dataset_ids: &[odf::DatasetID],
    ) -> Result<(), InternalError> {
        for dataset_id in dataset_ids {
            self.on_dataset_entry_removed(dataset_id).await?;
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
