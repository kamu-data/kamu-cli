// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use database_common::{InMemoryMapView, PaginationOpts, TransactionId, TransactionRef};
use dill::*;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::AccountRepository;
use kamu_datasets::*;

use super::InMemoryDatasetEntryState;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type Rows<'a> = InMemoryMapView<'a, odf::DatasetID, DatasetEntry>;
type NameClaims<'a> = InMemoryMapView<'a, (odf::AccountID, odf::DatasetName), odf::DatasetID>;

pub(crate) struct InMemoryDatasetEntryRepository {
    state: Arc<InMemoryDatasetEntryState>,
    transaction_id: Option<TransactionId>,
    account_repo: Arc<dyn AccountRepository>,
    removal_listeners: Vec<Arc<dyn DatasetEntryRemovalListener>>,
}

#[component(pub(crate))]
#[interface(dyn DatasetEntryRepository)]
impl InMemoryDatasetEntryRepository {
    pub fn new(
        state: Arc<InMemoryDatasetEntryState>,
        transaction_ref: Option<TransactionRef>,
        account_repo: Arc<dyn AccountRepository>,
        removal_listeners: Vec<Arc<dyn DatasetEntryRemovalListener>>,
    ) -> Self {
        Self {
            state,
            transaction_id: transaction_ref.map(|transaction_ref| transaction_ref.id()),
            account_repo,
            removal_listeners,
        }
    }

    /// Replaces each entry's owner with the owner's account as it is now, as
    /// the database repositories join `accounts`: rows keep the owner they
    /// were saved with, and an account rename does not touch them. An entry
    /// whose account is gone keeps its saved owner
    async fn with_current_owners(
        &self,
        mut entries: Vec<DatasetEntry>,
    ) -> Result<Vec<DatasetEntry>, InternalError> {
        let owner_ids: Vec<_> = entries
            .iter()
            .map(|entry| &entry.handle.account.did)
            .collect();
        let owners: HashMap<_, odf::ResourceOwnerHandle> = self
            .account_repo
            .get_accounts_by_ids(&owner_ids)
            .await
            .int_err()?
            .into_iter()
            .map(|account| (account.id.clone(), account.into()))
            .collect();

        for entry in &mut entries {
            if let Some(owner) = owners.get(&entry.handle.account.did) {
                entry.handle.account = owner.clone();
            }
        }
        Ok(entries)
    }

    async fn with_current_owner(&self, entry: DatasetEntry) -> Result<DatasetEntry, InternalError> {
        let mut entries = self.with_current_owners(vec![entry]).await?;
        Ok(entries.pop().unwrap())
    }

    fn stream_entries<'a>(
        entries: Result<Vec<DatasetEntry>, InternalError>,
    ) -> DatasetEntryStream<'a> {
        match entries {
            Ok(entries) => Box::pin(futures::stream::iter(entries.into_iter().map(Ok))),
            Err(e) => Box::pin(futures::stream::once(async { Err(e) })),
        }
    }

    /// The owner's entries, ordered by dataset name as the database
    /// repositories list them
    fn owned_entries<'a>(rows: &Rows<'a>, owner_id: &odf::AccountID) -> Vec<&'a DatasetEntry> {
        let mut entries: Vec<_> = rows
            .iter()
            .map(|(_, entry)| entry)
            .filter(|entry| &entry.handle.account.did == owner_id)
            .collect();
        entries.sort_by(|a, b| a.handle.name.as_str().cmp(b.handle.name.as_str()));
        entries
    }

    /// The owner's entry named `name`, compared case-insensitively
    fn entry_by_owner_and_name<'a>(
        rows: &Rows<'a>,
        owner_id: &odf::AccountID,
        name: &odf::DatasetName,
    ) -> Option<&'a DatasetEntry> {
        rows.iter()
            .map(|(_, entry)| entry)
            .find(|entry| &entry.handle.account.did == owner_id && &entry.handle.name == name)
    }

    /// The dataset holding a name claim, unless the claim is stale: its
    /// dataset is gone or has another name now
    fn name_holder<'a>(
        names: &NameClaims<'a>,
        rows: &Rows<'_>,
        name_key: &(odf::AccountID, odf::DatasetName),
    ) -> Option<&'a odf::DatasetID> {
        names.get(name_key).filter(|dataset_id| {
            rows.get(dataset_id).is_some_and(|entry| {
                entry.handle.account.did == name_key.0 && entry.handle.name == name_key.1
            })
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl DatasetEntryRepository for InMemoryDatasetEntryRepository {
    async fn dataset_entries_count(&self) -> Result<usize, DatasetEntriesCountError> {
        Ok(self
            .state
            .rows
            .read(self.transaction_id, |rows| rows.iter().count()))
    }

    async fn dataset_entries_count_by_owner_id(
        &self,
        owner_id: &odf::AccountID,
    ) -> Result<usize, InternalError> {
        Ok(self.state.rows.read(self.transaction_id, |rows| {
            Self::owned_entries(rows, owner_id).len()
        }))
    }

    async fn get_dataset_entries<'a>(
        &'a self,
        pagination: PaginationOpts,
    ) -> DatasetEntryStream<'a> {
        let dataset_entries_page = self.state.rows.read(self.transaction_id, |rows| {
            let mut entries: Vec<_> = rows.iter().map(|(_, entry)| entry).collect();
            entries.sort_by(|a, b| a.handle.did.cmp(&b.handle.did));
            entries
                .into_iter()
                .skip(pagination.offset)
                .take(pagination.limit)
                .cloned()
                .collect::<Vec<_>>()
        });

        Self::stream_entries(self.with_current_owners(dataset_entries_page).await)
    }

    async fn get_dataset_entry(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<DatasetEntry, GetDatasetEntryError> {
        let entry = self
            .state
            .rows
            .read(self.transaction_id, |rows| rows.get(dataset_id).cloned())
            .ok_or_else(|| DatasetEntryNotFoundError::new(dataset_id.clone()))?;
        Ok(self.with_current_owner(entry).await?)
    }

    async fn find_dataset_entry_by_resource_id(
        &self,
        resource_id: &odf::ResourceID,
    ) -> Result<Option<DatasetEntry>, InternalError> {
        let maybe_entry = self.state.rows.read(self.transaction_id, |rows| {
            rows.iter()
                .map(|(_, entry)| entry)
                .find(|entry| &entry.resource_id == resource_id)
                .cloned()
        });
        match maybe_entry {
            Some(entry) => Ok(Some(self.with_current_owner(entry).await?)),
            None => Ok(None),
        }
    }

    async fn get_multiple_dataset_entries<'a>(
        &'a self,
        dataset_ids: &[Cow<'a, odf::DatasetID>],
    ) -> Result<DatasetEntriesResolution, GetMultipleDatasetEntriesError> {
        let mut resolution = self.state.rows.read(self.transaction_id, |rows| {
            let mut resolution = DatasetEntriesResolution::default();
            for dataset_id in dataset_ids {
                if let Some(dataset_entry) = rows.get(dataset_id) {
                    resolution.resolved_entries.push(dataset_entry.clone());
                } else {
                    resolution
                        .unresolved_entries
                        .push(dataset_id.as_ref().clone());
                }
            }
            resolution
        });
        resolution.resolved_entries = self
            .with_current_owners(resolution.resolved_entries)
            .await?;
        Ok(resolution)
    }

    async fn get_dataset_entry_by_owner_and_name(
        &self,
        owner_id: &odf::AccountID,
        name: &odf::DatasetName,
    ) -> Result<DatasetEntry, GetDatasetEntryByNameError> {
        let entry = self
            .state
            .rows
            .read(self.transaction_id, |rows| {
                Self::entry_by_owner_and_name(rows, owner_id, name).cloned()
            })
            .ok_or_else(|| DatasetEntryByNameNotFoundError::new(owner_id.clone(), name.clone()))?;
        Ok(self.with_current_owner(entry).await?)
    }

    async fn get_dataset_entries_by_owner_id<'a>(
        &'a self,
        owner_id: &odf::AccountID,
        pagination: PaginationOpts,
    ) -> DatasetEntryStream<'a> {
        let dataset_entries_page = self.state.rows.read(self.transaction_id, |rows| {
            Self::owned_entries(rows, owner_id)
                .into_iter()
                .skip(pagination.offset)
                .take(pagination.limit)
                .cloned()
                .collect::<Vec<_>>()
        });

        Self::stream_entries(self.with_current_owners(dataset_entries_page).await)
    }

    async fn get_dataset_entries_by_owner_and_name<'a>(
        &self,
        owner_id_dataset_name_pairs: &'a [&'a (odf::AccountID, odf::DatasetName)],
    ) -> Result<Vec<DatasetEntry>, GetDatasetEntriesByNameError> {
        let found_entries = self.state.rows.read(self.transaction_id, |rows| {
            owner_id_dataset_name_pairs
                .iter()
                .filter_map(|(owner_id, dataset_name)| {
                    Self::entry_by_owner_and_name(rows, owner_id, dataset_name).cloned()
                })
                .collect::<Vec<_>>()
        });
        let mut found_entries = self.with_current_owners(found_entries).await?;

        found_entries.sort_by(|a, b| {
            use std::cmp::Ordering;

            match a.handle.account.name.cmp(&b.handle.account.name) {
                Ordering::Equal => a.handle.name.cmp(&b.handle.name),
                owner_id_cmp_res @ (Ordering::Greater | Ordering::Less) => owner_id_cmp_res,
            }
        });

        Ok(found_entries)
    }

    async fn save_dataset_entry(
        &self,
        dataset_entry: &DatasetEntry,
    ) -> Result<(), SaveDatasetEntryError> {
        let handle = &dataset_entry.handle;
        let name_key = (handle.account.did.clone(), handle.name.clone());
        self.state.names.write(self.transaction_id, |names| {
            self.state.rows.write(self.transaction_id, |rows| {
                if rows.view().contains_key(&handle.did) {
                    return Err(SaveDatasetEntryErrorDuplicate::new(handle.did.clone()).into());
                }
                if Self::name_holder(&names.view(), &rows.view(), &name_key).is_some() {
                    return Err(DatasetEntryNameCollisionError::new(
                        handle.account.clone(),
                        handle.name.clone(),
                    )
                    .into());
                }
                if rows
                    .view()
                    .iter()
                    .any(|(_, entry)| entry.resource_id == dataset_entry.resource_id)
                {
                    // A resource ID is generated per new entry; a reused one is a bug
                    return InternalError::bail(format!(
                        "Dataset resource ID {} is already taken",
                        dataset_entry.resource_id
                    ))
                    .map_err(SaveDatasetEntryError::Internal);
                }

                names.put(name_key.clone(), handle.did.clone());
                rows.put(handle.did.clone(), dataset_entry.clone());
                Ok(())
            })
        })
    }

    async fn update_dataset_entry_name(
        &self,
        dataset_handle: &odf::DatasetHandle,
        new_name: &odf::DatasetName,
    ) -> Result<(), UpdateDatasetEntryNameError> {
        let dataset_id = &dataset_handle.did;
        self.state.names.write(self.transaction_id, |names| {
            self.state.rows.write(self.transaction_id, |rows| {
                let Some(owner_id) = rows
                    .view()
                    .get(dataset_id)
                    .map(|e| e.handle.account.did.clone())
                else {
                    return Err(DatasetEntryNotFoundError::new(dataset_id.clone()).into());
                };
                let new_name_key = (owner_id, new_name.clone());
                let held_by_this_dataset =
                    Self::name_holder(&names.view(), &rows.view(), &new_name_key)
                        .map(|holder_id| holder_id == dataset_id);
                match held_by_this_dataset {
                    Some(true) => {}
                    Some(false) => {
                        return Err(DatasetEntryNameCollisionError::new(
                            dataset_handle.account.clone(),
                            new_name.clone(),
                        )
                        .into());
                    }
                    None => names.put(new_name_key, dataset_id.clone()),
                }

                // The claim on the old name is left to go stale: deleting it would
                // conflict with a concurrent rename, which Postgres lets win
                let new_name = new_name.clone();
                rows.update(dataset_id.clone(), move |entry| {
                    let mut entry = entry.clone();
                    entry.handle.name = new_name.clone();
                    entry
                });
                Ok(())
            })
        })
    }

    async fn delete_dataset_entry(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<(), DeleteEntryDatasetError> {
        let deletion_result = self
            .delete_dataset_entries(&[Cow::Borrowed(dataset_id)])
            .await
            .map_err(|e| match e {
                DeleteDatasetEntriesError::Internal(e) => DeleteEntryDatasetError::Internal(e),
            })?;

        if deletion_result.deleted_dataset_ids.is_empty() {
            return Err(DatasetEntryNotFoundError::new(dataset_id.clone()).into());
        }

        Ok(())
    }

    async fn delete_dataset_entries<'a>(
        &self,
        dataset_ids: &[Cow<'a, odf::DatasetID>],
    ) -> Result<DatasetEntriesDeletionResult, DeleteDatasetEntriesError> {
        if dataset_ids.is_empty() {
            return Ok(DatasetEntriesDeletionResult::default());
        }

        let deleted_dataset_ids = self.state.names.write(self.transaction_id, |names| {
            self.state.rows.write(self.transaction_id, |rows| {
                let deleted_entries: Vec<_> = dataset_ids
                    .iter()
                    .filter_map(|dataset_id| rows.view().get(dataset_id.as_ref()).cloned())
                    .collect();
                for entry in &deleted_entries {
                    names.delete((entry.handle.account.did.clone(), entry.handle.name.clone()));
                    rows.delete(entry.handle.did.clone());
                }
                deleted_entries
                    .into_iter()
                    .map(|entry| entry.handle.did)
                    .collect::<Vec<_>>()
            })
        });

        let deletion_result = DatasetEntriesDeletionResult::from_deleted_dataset_ids(
            dataset_ids,
            deleted_dataset_ids,
        );

        if !deletion_result.deleted_dataset_ids.is_empty() {
            for listener in &self.removal_listeners {
                listener
                    .on_dataset_entries_removed(&deletion_result.deleted_dataset_ids)
                    .await
                    .int_err()?;
            }
        }

        Ok(deletion_result)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
