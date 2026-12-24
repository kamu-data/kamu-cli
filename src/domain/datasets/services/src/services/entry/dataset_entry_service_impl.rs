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
use std::sync::{Arc, RwLock};

use database_common::{EntityPageListing, EntityPageStreamer, PaginationOpts};
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_accounts::{AccountService, Principal};
use kamu_core::TenancyConfig;
use kamu_datasets::*;
use time_source::SystemTimeSource;

use super::{CreateDatasetEntryError, DatasetEntryWriter, RenameDatasetEntryError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct DatasetEntryServiceImpl {
    time_source: Arc<dyn SystemTimeSource>,
    dataset_entry_repo: Arc<dyn DatasetEntryRepository>,
    dataset_storage_unit: Arc<dyn odf::DatasetStorageUnit>,
    account_svc: Arc<dyn AccountService>,
    principal: Arc<Principal>,
    tenancy_config: Arc<TenancyConfig>,
    cache: Arc<RwLock<Cache>>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// TODO: This cache is highly sub-optimal. It lives in a transient scope and
// with `DatasetEntryServiceImpl` being registered under three interfaces
// each instance gets its own cache. It also does not react to account renames
// and deletions which may cause issues. It also highly complicates this service.
// In future we should replace this cache with repo-level caching of accounts and dataset entries
// using a transaction-wide scope and handling invalidation on writes. This will
// extend the benefits of caching far beyond this service.
#[derive(Default)]
struct Cache {
    datasets: DatasetsCache,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
struct DatasetsCache {
    datasets_by_id: HashMap<odf::DatasetID, Arc<dyn odf::Dataset>>,
    entries_by_id: HashMap<odf::DatasetID, DatasetEntry>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn DatasetEntryService)]
#[dill::interface(dyn DatasetEntryWriter)]
#[dill::interface(dyn DatasetRegistry)]
impl DatasetEntryServiceImpl {
    pub fn new(
        time_source: Arc<dyn SystemTimeSource>,
        dataset_entry_repo: Arc<dyn DatasetEntryRepository>,
        dataset_storage_unit: Arc<dyn odf::DatasetStorageUnit>,
        account_svc: Arc<dyn AccountService>,
        principal: Arc<Principal>,
        tenancy_config: Arc<TenancyConfig>,
    ) -> Self {
        Self {
            time_source,
            dataset_entry_repo,
            dataset_storage_unit,
            account_svc,
            principal,
            tenancy_config,
            cache: Arc::new(RwLock::new(Cache::default())),
        }
    }

    fn update_entries_cache<'a, I>(&self, entries: I)
    where
        I: IntoIterator<Item = &'a DatasetEntry>,
    {
        let mut writable_cache = self.cache.write().unwrap();
        for entry in entries {
            writable_cache
                .datasets
                .entries_by_id
                .insert(entry.handle.did.clone(), entry.clone());
        }
    }

    /// The account owning the dataset an alias names; `None` when the alias is
    /// bare and the principal has no account to scope it
    fn alias_owner_name<'a>(
        &'a self,
        alias: &'a odf::DatasetAlias,
    ) -> Option<&'a odf::AccountName> {
        alias
            .account_name
            .as_ref()
            .or_else(|| self.tenancy_config.bare_alias_account_name(&self.principal))
    }

    async fn list_all_entries(
        &self,
        pagination: PaginationOpts,
    ) -> Result<EntityPageListing<DatasetEntry>, ListDatasetEntriesError> {
        use futures::TryStreamExt;

        let total_count = self
            .dataset_entry_repo
            .dataset_entries_count()
            .await
            .int_err()?;
        let entries: Vec<DatasetEntry> = self
            .dataset_entry_repo
            .get_dataset_entries(pagination)
            .await
            .try_collect()
            .await?;

        self.update_entries_cache(&entries);

        Ok(EntityPageListing {
            list: entries,
            total_count,
        })
    }

    async fn list_all_dataset_handles(
        &self,
        pagination: PaginationOpts,
    ) -> Result<EntityPageListing<odf::DatasetHandle>, InternalError> {
        let dataset_entry_listing = self.list_all_entries(pagination).await.int_err()?;

        Ok(EntityPageListing {
            total_count: dataset_entry_listing.total_count,
            list: dataset_entry_listing
                .list
                .into_iter()
                .map(|e| e.handle)
                .collect(),
        })
    }

    async fn list_entries_owned_by(
        &self,
        owner_id: &odf::AccountID,
        pagination: PaginationOpts,
    ) -> Result<EntityPageListing<DatasetEntry>, ListDatasetEntriesError> {
        use futures::TryStreamExt;

        let total_count = self
            .dataset_entry_repo
            .dataset_entries_count_by_owner_id(owner_id)
            .await?;
        let entries: Vec<DatasetEntry> = self
            .dataset_entry_repo
            .get_dataset_entries_by_owner_id(owner_id, pagination)
            .await
            .try_collect()
            .await?;

        self.update_entries_cache(&entries);

        Ok(EntityPageListing {
            list: entries,
            total_count,
        })
    }

    async fn list_all_dataset_handles_by_owner_id(
        &self,
        owner_id: &odf::AccountID,
        pagination: PaginationOpts,
    ) -> Result<EntityPageListing<odf::DatasetHandle>, InternalError> {
        let dataset_entry_listing = self
            .list_entries_owned_by(owner_id, pagination)
            .await
            .int_err()?;

        Ok(EntityPageListing {
            total_count: dataset_entry_listing.total_count,
            list: dataset_entry_listing
                .list
                .into_iter()
                .map(|e| e.handle)
                .collect(),
        })
    }

    async fn resolve_dataset_handles_by_dataset_ids<'a>(
        &'a self,
        dataset_ids: &[Cow<'a, odf::DatasetID>],
    ) -> Result<odf::dataset::ResolveDatasetHandlesByRefsResponse, InternalError> {
        let entries_resolution_by_ids = self.get_multiple_entries(dataset_ids).await.int_err()?;

        let mut resolved_handles =
            Vec::with_capacity(entries_resolution_by_ids.resolved_entries.len());
        let mut unresolved_refs =
            Vec::with_capacity(entries_resolution_by_ids.unresolved_entries.len());

        for entry in entries_resolution_by_ids.resolved_entries {
            resolved_handles.push((entry.handle.did.as_local_ref(), entry.handle));
        }

        for unresolved_dataset_id in entries_resolution_by_ids.unresolved_entries {
            let dataset_ref = unresolved_dataset_id.as_local_ref();
            unresolved_refs.push((
                dataset_ref.clone(),
                odf::DatasetNotFoundError::new(dataset_ref).into(),
            ));
        }

        Ok(odf::dataset::ResolveDatasetHandlesByRefsResponse {
            resolved_handles,
            unresolved_refs,
        })
    }

    async fn resolve_dataset_handles_by_dataset_aliases(
        &self,
        dataset_aliases: &[&odf::DatasetAlias],
    ) -> Result<odf::dataset::ResolveDatasetHandlesByRefsResponse, InternalError> {
        // Requested aliases by the dataset they name: a bare alias and a qualified one
        // may name the same dataset, and results are reported under the aliases as
        // requested. A bare alias without an account to scope it names no dataset
        let mut requested_aliases: HashMap<odf::DatasetAliasResolved, Vec<&odf::DatasetAlias>> =
            HashMap::with_capacity(dataset_aliases.len());
        let mut unscoped_aliases = Vec::new();

        for &dataset_alias in dataset_aliases {
            if let Some(owner_name) = self.alias_owner_name(dataset_alias) {
                requested_aliases
                    .entry(dataset_alias.as_resolved(owner_name))
                    .or_default()
                    .push(dataset_alias);
            } else {
                unscoped_aliases.push(dataset_alias);
            }
        }

        let lookup_keys: Vec<_> = requested_aliases.keys().collect();
        let entries = self
            .dataset_entry_repo
            .get_dataset_entries_by_aliases(&lookup_keys)
            .await
            .int_err()?;
        self.update_entries_cache(&entries);

        let mut resolved_handles = Vec::with_capacity(dataset_aliases.len());
        for entry in entries {
            let Some(aliases) = requested_aliases.remove(&entry.handle.alias()) else {
                continue;
            };
            for dataset_alias in aliases {
                resolved_handles.push((dataset_alias.as_local_ref(), entry.handle.clone()));
            }
        }

        let unresolved_refs = requested_aliases
            .into_values()
            .flatten()
            .chain(unscoped_aliases)
            .map(|dataset_alias| {
                let dataset_ref = dataset_alias.as_local_ref();
                let e = odf::DatasetNotFoundError::new(dataset_ref.clone());
                (dataset_ref, e.into())
            })
            .collect();

        Ok(odf::dataset::ResolveDatasetHandlesByRefsResponse {
            resolved_handles,
            unresolved_refs,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl DatasetEntryService for DatasetEntryServiceImpl {
    fn all_entries(&self) -> DatasetEntryStream<'_> {
        EntityPageStreamer::default().into_stream(
            || async { Ok(()) },
            |_, pagination| {
                let list_fut = self.list_all_entries(pagination);
                async { list_fut.await.int_err() }
            },
        )
    }

    fn entries_owned_by(&self, owner_id: &odf::AccountID) -> DatasetEntryStream<'_> {
        let owner_id = owner_id.clone();

        EntityPageStreamer::default().into_stream(
            || async { Ok(Arc::new(owner_id)) },
            move |owner_id, pagination| async move {
                self.list_entries_owned_by(&owner_id, pagination)
                    .await
                    .int_err()
            },
        )
    }

    async fn get_entry(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<DatasetEntry, GetDatasetEntryError> {
        // Try cache first
        {
            let readable_cache = &self.cache.read().unwrap();
            if let Some(dataset_entry) = readable_cache.datasets.entries_by_id.get(dataset_id) {
                return Ok(dataset_entry.clone());
            }
        }

        // No luck, resolve in db
        let dataset_entry = self
            .dataset_entry_repo
            .get_dataset_entry(dataset_id)
            .await?;

        // Update cache
        self.update_entries_cache(std::iter::once(&dataset_entry));

        Ok(dataset_entry)
    }

    async fn get_multiple_entries(
        &self,
        dataset_ids: &[Cow<odf::DatasetID>],
    ) -> Result<DatasetEntriesResolution, GetMultipleDatasetEntriesError> {
        let mut cached_entries = Vec::with_capacity(dataset_ids.len());
        let mut missing_ids = Vec::with_capacity(dataset_ids.len());

        // Try if some of these IDs have cached entries
        {
            // Read lock on cache
            let readable_cache = self.cache.read().unwrap();
            for dataset_id in dataset_ids {
                if let Some(entry) = readable_cache.datasets.entries_by_id.get(dataset_id) {
                    cached_entries.push(entry.clone());
                } else {
                    missing_ids.push(dataset_id.clone());
                }
            }
        }

        Ok(if !missing_ids.is_empty() {
            // Query missing entries from DB
            let mut fetched: DatasetEntriesResolution = self
                .dataset_entry_repo
                .get_multiple_dataset_entries(&missing_ids)
                .await?;

            // Update cache with fetched entries
            self.update_entries_cache(fetched.resolved_entries.iter());

            // Extend fetched with cached
            fetched.resolved_entries.extend(cached_entries);

            fetched
        } else {
            // Purely cached resolution
            DatasetEntriesResolution {
                resolved_entries: cached_entries,
                unresolved_entries: vec![],
            }
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl odf::dataset::DatasetHandleResolver for DatasetEntryServiceImpl {
    #[tracing::instrument(level = "debug", skip_all, fields(%dataset_ref))]
    async fn resolve_dataset_handle_by_ref(
        &self,
        dataset_ref: &odf::DatasetRef,
    ) -> Result<odf::DatasetHandle, odf::DatasetRefUnresolvedError> {
        match dataset_ref {
            odf::DatasetRef::Handle(h) => Ok(h.clone()),
            odf::DatasetRef::Alias(alias) => {
                let not_found = || {
                    odf::DatasetRefUnresolvedError::NotFound(odf::DatasetNotFoundError::new(
                        dataset_ref.clone(),
                    ))
                };
                let owner_name = self.alias_owner_name(alias).ok_or_else(not_found)?;

                match self
                    .dataset_entry_repo
                    .get_dataset_entry_by_alias(&alias.as_resolved(owner_name))
                    .await
                {
                    Ok(entry) => {
                        self.update_entries_cache(std::iter::once(&entry));

                        Ok(entry.handle)
                    }
                    Err(GetDatasetEntryByNameError::NotFound(_)) => Err(not_found()),
                    Err(GetDatasetEntryByNameError::Internal(e)) => {
                        Err(odf::DatasetRefUnresolvedError::Internal(e))
                    }
                }
            }
            odf::DatasetRef::ID(id) => match self.get_entry(id).await {
                Ok(entry) => Ok(entry.handle),
                Err(GetDatasetEntryError::NotFound(_)) => Err(
                    odf::DatasetRefUnresolvedError::NotFound(odf::DatasetNotFoundError {
                        dataset_ref: dataset_ref.clone(),
                    }),
                ),
                Err(GetDatasetEntryError::Internal(e)) => {
                    Err(odf::DatasetRefUnresolvedError::Internal(e))
                }
            },
        }
    }

    #[tracing::instrument(level = "debug", skip_all, fields(dataset_refs_count = dataset_refs.len()))]
    async fn resolve_dataset_handles_by_refs(
        &self,
        dataset_refs: &[&odf::DatasetRef],
    ) -> Result<odf::dataset::ResolveDatasetHandlesByRefsResponse, InternalError> {
        let mut resolved_handles = Vec::with_capacity(dataset_refs.len());

        let mut dataset_ids = Vec::new();
        let mut dataset_aliases = Vec::new();

        for dataset_ref in dataset_refs {
            match dataset_ref {
                odf::DatasetRef::Handle(h) => {
                    // 1. We got lucky and nothing to do.
                    resolved_handles.push(((*dataset_ref).clone(), h.clone()));
                }
                odf::DatasetRef::ID(id) => {
                    // Store for later resolving.
                    dataset_ids.push(Cow::Borrowed(id));
                }
                odf::DatasetRef::Alias(alias) => {
                    // Store for later resolving.
                    dataset_aliases.push(alias);
                }
            }
        }

        // 2. Resolve IDs.
        let resolution_by_ids = self
            .resolve_dataset_handles_by_dataset_ids(&dataset_ids)
            .await?;
        resolved_handles.extend(resolution_by_ids.resolved_handles);

        // 3. Resolve aliases.
        let resolution_by_aliases = self
            .resolve_dataset_handles_by_dataset_aliases(&dataset_aliases)
            .await?;
        resolved_handles.extend(resolution_by_aliases.resolved_handles);

        let unresolved_refs = {
            let mut v = Vec::with_capacity(
                resolution_by_ids.unresolved_refs.len()
                    + resolution_by_aliases.unresolved_refs.len(),
            );
            v.extend(resolution_by_ids.unresolved_refs);
            v.extend(resolution_by_aliases.unresolved_refs);
            v
        };

        Ok(odf::dataset::ResolveDatasetHandlesByRefsResponse {
            resolved_handles,
            unresolved_refs,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl DatasetRegistry for DatasetEntryServiceImpl {
    #[tracing::instrument(level = "debug", skip_all)]
    fn all_dataset_handles(&self) -> odf::dataset::DatasetHandleStream<'_> {
        EntityPageStreamer::default().into_stream(
            || async { Ok(()) },
            |_, pagination| self.list_all_dataset_handles(pagination),
        )
    }

    #[tracing::instrument(level = "debug", skip_all)]
    async fn all_dataset_handles_paged(
        &self,
        pagination: PaginationOpts,
    ) -> Result<Vec<odf::DatasetHandle>, InternalError> {
        let listing = self.list_all_dataset_handles(pagination).await?;
        Ok(listing.list)
    }

    #[tracing::instrument(level = "debug", skip_all, fields(%owner_name))]
    fn all_dataset_handles_by_owner_name(
        &self,
        owner_name: &odf::AccountName,
    ) -> odf::dataset::DatasetHandleStream<'_> {
        let owner_name = owner_name.clone();

        EntityPageStreamer::default().into_stream(
            move || async move {
                let owner_id = self
                    .account_svc
                    .account_by_name(&owner_name)
                    .await?
                    .map(|owner| owner.id);
                Ok(Arc::new(owner_id))
            },
            move |owner_id_maybe, pagination| async move {
                if let Some(owner_id) = owner_id_maybe.as_ref() {
                    return self
                        .list_all_dataset_handles_by_owner_id(owner_id, pagination)
                        .await;
                }

                Ok(EntityPageListing {
                    list: Vec::new(),
                    total_count: 0,
                })
            },
        )
    }

    #[tracing::instrument(level = "debug", skip_all, fields(%owner_name))]
    async fn all_dataset_handles_by_owner_name_paged(
        &self,
        owner_name: &odf::AccountName,
        pagination: PaginationOpts,
    ) -> Result<Vec<odf::DatasetHandle>, InternalError> {
        let Some(owner) = self.account_svc.account_by_name(owner_name).await? else {
            return Ok(Vec::new());
        };

        let listing = self
            .list_all_dataset_handles_by_owner_id(&owner.id, pagination)
            .await?;
        Ok(listing.list)
    }

    fn all_dataset_handles_by_owner_id(
        &self,
        owner_id: &odf::AccountID,
    ) -> odf::dataset::DatasetHandleStream<'_> {
        let owner_id = owner_id.clone();

        EntityPageStreamer::default().into_stream(
            move || async { Ok(owner_id) },
            move |owner_id, pagination| async move {
                self.list_all_dataset_handles_by_owner_id(&owner_id, pagination)
                    .await
            },
        )
    }

    #[tracing::instrument(level = "debug", skip_all, fields(%owner_id))]
    async fn all_dataset_handles_by_owner_id_paged(
        &self,
        owner_id: &odf::AccountID,
        pagination: PaginationOpts,
    ) -> Result<Vec<odf::DatasetHandle>, InternalError> {
        let listing = self
            .list_all_dataset_handles_by_owner_id(owner_id, pagination)
            .await?;
        Ok(listing.list)
    }

    #[tracing::instrument(level = "debug", skip_all, fields(?dataset_ids))]
    async fn resolve_multiple_dataset_handles_by_ids(
        &self,
        dataset_ids: &[Cow<odf::DatasetID>],
    ) -> Result<DatasetHandlesResolution, GetMultipleDatasetsError> {
        let entries_resolution = self.get_multiple_entries(dataset_ids).await.int_err()?;

        let resolved_handles = entries_resolution
            .resolved_entries
            .into_iter()
            .map(|e| e.handle)
            .collect();

        let unresolved_datasets = entries_resolution
            .unresolved_entries
            .into_iter()
            .map(|id| {
                (
                    id.clone(),
                    odf::DatasetRefUnresolvedError::NotFound(odf::DatasetNotFoundError {
                        dataset_ref: id.into_local_ref(),
                    }),
                )
            })
            .collect();

        Ok(DatasetHandlesResolution {
            resolved_handles,
            unresolved_datasets,
        })
    }

    // Note: in future we will be resolving storage repository,
    // but for now we have just a single one
    async fn get_dataset_by_handle(&self, dataset_handle: &odf::DatasetHandle) -> ResolvedDataset {
        let maybe_cached_dataset = {
            let readable_cache = self.cache.read().unwrap();
            readable_cache
                .datasets
                .datasets_by_id
                .get(&dataset_handle.did)
                .cloned()
        };

        if let Some(cached_dataset) = maybe_cached_dataset {
            ResolvedDataset::new(cached_dataset, dataset_handle.clone())
        } else {
            // Note: in future we will be resolving storage repository,
            // but for now we have just a single one
            let dataset = self
                .dataset_storage_unit
                .get_stored_dataset_by_id(&dataset_handle.did)
                .await
                .expect("Dataset must exist");

            let writable_cache = &mut self.cache.write().unwrap();
            writable_cache
                .datasets
                .datasets_by_id
                .insert(dataset_handle.did.clone(), dataset.clone());

            ResolvedDataset::new(dataset, dataset_handle.clone())
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl DatasetEntryWriter for DatasetEntryServiceImpl {
    async fn create_entry(
        &self,
        dataset_handle: &odf::DatasetHandle,
    ) -> Result<(), CreateDatasetEntryError> {
        match self
            .dataset_entry_repo
            .get_dataset_entry(&dataset_handle.did)
            .await
        {
            Ok(_) => return Ok(()), // idempotent handling of duplicates
            Err(GetDatasetEntryError::NotFound(_)) => { /* happy case, create record */ }
            Err(GetDatasetEntryError::Internal(e)) => {
                return Err(CreateDatasetEntryError::Internal(e));
            }
        }

        let entry = DatasetEntry::new(dataset_handle.clone(), self.time_source.now());

        self.dataset_entry_repo
            .save_dataset_entry(&entry)
            .await
            .map_err(|e| match e {
                SaveDatasetEntryError::Duplicate(e) => CreateDatasetEntryError::DuplicateId(e),
                SaveDatasetEntryError::NameCollision(e) => {
                    CreateDatasetEntryError::NameCollision(e)
                }
                SaveDatasetEntryError::Internal(e) => CreateDatasetEntryError::Internal(e),
            })?;

        self.update_entries_cache(std::iter::once(&entry));

        Ok(())
    }

    async fn rename_entry(
        &self,
        dataset_handle: &odf::DatasetHandle,
        new_dataset_name: &odf::DatasetName,
    ) -> Result<(), RenameDatasetEntryError> {
        self.dataset_entry_repo
            .update_dataset_entry_name(dataset_handle, new_dataset_name)
            .await
            .map_err(|e| match e {
                UpdateDatasetEntryNameError::Internal(e) => RenameDatasetEntryError::Internal(e),
                UpdateDatasetEntryNameError::NotFound(e) => {
                    // should not happen normally, since we resolved the handle earlier
                    RenameDatasetEntryError::Internal(e.int_err())
                }
                UpdateDatasetEntryNameError::NameCollision(e) => {
                    RenameDatasetEntryError::NameCollision(e)
                }
            })?;

        // Update name in cache, if cached
        {
            let mut writable_cache = self.cache.write().unwrap();
            if let Some(entry) = writable_cache
                .datasets
                .entries_by_id
                .get_mut(&dataset_handle.did)
            {
                entry.handle.name = new_dataset_name.clone();
            }
        }

        Ok(())
    }

    async fn remove_entries(
        &self,
        dataset_handles: &[odf::DatasetHandle],
    ) -> Result<(), InternalError> {
        let dataset_ids = dataset_handles
            .iter()
            .map(|dataset_handle| Cow::Borrowed(&dataset_handle.did))
            .collect::<Vec<_>>();

        // Remove entry in repository
        self.dataset_entry_repo
            .delete_dataset_entries(&dataset_ids)
            .await
            .map_err(|e| match e {
                DeleteDatasetEntriesError::Internal(e) => e,
            })?;

        // Remove entries from cache
        {
            let mut writable_cache = self.cache.write().unwrap();
            for dataset_handle in dataset_handles {
                writable_cache
                    .datasets
                    .datasets_by_id
                    .remove(&dataset_handle.did);
                writable_cache
                    .datasets
                    .entries_by_id
                    .remove(&dataset_handle.did);
            }
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
