// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::sync::Arc;

use database_common::{PaginationOpts, collect_stream_page};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::{
    AccountService,
    DEFAULT_ACCOUNT_NAME,
    DEFAULT_ACCOUNT_NAME_STR,
    GetAccountByNameError,
    Principal,
};
use kamu_core::TenancyConfig;
use kamu_datasets::{
    DatasetHandlesResolution,
    DatasetRegistry,
    GetMultipleDatasetsError,
    ResolvedDataset,
};
use odf::dataset::ResolveDatasetHandlesByRefsResponse;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn DatasetRegistry)]
pub struct DatasetRegistrySoloUnitBridge {
    dataset_storage_unit: Arc<dyn odf::DatasetStorageUnit>,
    principal: Arc<Principal>,
    account_service: Arc<dyn AccountService>,
    tenancy_config: Arc<TenancyConfig>,
}

impl DatasetRegistrySoloUnitBridge {
    /// `None` for a bare alias the principal has no account to scope
    fn resolve_full_alias(&self, alias: &odf::DatasetAlias) -> Option<odf::DatasetAliasResolved> {
        match self.tenancy_config.as_ref() {
            TenancyConfig::SingleTenant => {
                assert!(
                    alias.account_name.is_none()
                        || alias.account_name.as_ref().unwrap() == DEFAULT_ACCOUNT_NAME_STR,
                    "Multi-tenant refs shouldn't have reached down to here with earlier \
                     validations"
                );
                Some(alias.as_resolved(&DEFAULT_ACCOUNT_NAME))
            }
            TenancyConfig::MultiTenant => {
                if let Some(account_name) = &alias.account_name {
                    Some(odf::DatasetAliasResolved::new(
                        account_name.clone(),
                        alias.dataset_name.clone(),
                    ))
                } else {
                    let owner_name = self
                        .tenancy_config
                        .bare_alias_account_name(&self.principal)?;
                    Some(odf::DatasetAliasResolved::new(
                        owner_name.clone(),
                        alias.dataset_name.clone(),
                    ))
                }
            }
        }
    }

    async fn resolve_account(
        &self,
        alias: &odf::DatasetAlias,
    ) -> Result<odf::ResourceOwnerHandle, GetAccountByNameError> {
        let account_name = match (&alias.account_name, self.tenancy_config.as_ref()) {
            (Some(account_name), _) => account_name,
            (None, TenancyConfig::SingleTenant) => &DEFAULT_ACCOUNT_NAME,
            (None, TenancyConfig::MultiTenant) => {
                panic!("Alias `{alias}` has no account in a multi-tenant repo")
            }
        };

        // Quick check agains the subject as most likely account
        if let Principal::User(acc) = self.principal.as_ref()
            && acc.name == *account_name
        {
            Ok(acc.cheap_clone())
        } else {
            self.account_service
                .get_account_by_name(account_name)
                .await
                .map(Into::into)
        }
    }

    async fn read_dataset_kind(&self, dataset: &dyn odf::Dataset) -> odf::DatasetKind {
        // TODO: PERF: Knowing kind without a database entry currently requires full metadata scan
        let mut seed_visitor = odf::dataset::SearchSeedVisitor::new();
        use odf::dataset::MetadataChainExt;
        dataset
            .as_metadata_chain()
            .accept(&mut [&mut seed_visitor])
            .await
            .unwrap();
        let seed = seed_visitor
            .into_event()
            .expect("No Seed event in the dataset");

        seed.dataset_kind
    }

    async fn resolve_dataset_handle_by_id(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<odf::DatasetHandle, odf::DatasetRefUnresolvedError> {
        let dataset = self
            .dataset_storage_unit
            .get_stored_dataset_by_id(dataset_id)
            .await
            .map_err(odf::DatasetRefUnresolvedError::from)?;

        let alias = odf::dataset::read_dataset_alias(dataset.as_ref()).await?;

        let account = self.resolve_account(&alias).await.int_err()?;

        let kind = self.read_dataset_kind(dataset.as_ref()).await;

        Ok(odf::DatasetHandle::new_with_seeded_id(
            account,
            dataset_id.clone(),
            alias.dataset_name,
            kind,
        ))
    }
}

#[async_trait::async_trait]
impl odf::dataset::DatasetHandleResolver for DatasetRegistrySoloUnitBridge {
    async fn resolve_dataset_handle_by_ref(
        &self,
        dataset_ref: &odf::DatasetRef,
    ) -> Result<odf::DatasetHandle, odf::DatasetRefUnresolvedError> {
        match dataset_ref {
            odf::DatasetRef::Handle(h) => Ok(h.clone()),
            odf::DatasetRef::Alias(alias) => {
                if let Some(normalized_alias) = self.resolve_full_alias(alias) {
                    use futures::StreamExt;
                    let mut datasets = self.all_dataset_handles();
                    while let Some(hdl) = datasets.next().await {
                        let hdl = hdl?;
                        if hdl.alias() == normalized_alias {
                            return Ok(hdl);
                        }
                    }
                }
                Err(odf::DatasetRefUnresolvedError::NotFound(
                    odf::DatasetNotFoundError {
                        dataset_ref: alias.as_local_ref(),
                    },
                ))
            }
            odf::DatasetRef::ID(dataset_id) => self.resolve_dataset_handle_by_id(dataset_id).await,
        }
    }

    async fn resolve_dataset_handles_by_refs(
        &self,
        dataset_refs: &[&odf::DatasetRef],
    ) -> Result<ResolveDatasetHandlesByRefsResponse, InternalError> {
        let mut resolved_refs = Vec::with_capacity(dataset_refs.len());
        let mut inaccessible_refs = Vec::new();

        for dataset_ref in dataset_refs {
            let dataset_ref_clone = (*dataset_ref).clone();

            match self.resolve_dataset_handle_by_ref(dataset_ref).await {
                Ok(handle) => {
                    resolved_refs.push((dataset_ref_clone, handle));
                }
                Err(e) => {
                    inaccessible_refs.push((dataset_ref_clone, e));
                }
            }
        }

        Ok(ResolveDatasetHandlesByRefsResponse {
            resolved_handles: resolved_refs,
            unresolved_refs: inaccessible_refs,
        })
    }
}

#[async_trait::async_trait]
impl DatasetRegistry for DatasetRegistrySoloUnitBridge {
    fn all_dataset_handles(&self) -> odf::dataset::DatasetHandleStream<'_> {
        Box::pin(async_stream::try_stream! {
            use futures::TryStreamExt;
            let mut dataset_ids_stream = self.dataset_storage_unit.stored_dataset_ids();
            while let Some(dataset_id) = dataset_ids_stream.try_next().await? {
                let dataset_handle = self
                    .resolve_dataset_handle_by_id(&dataset_id)
                    .await
                    .int_err()?;

                yield dataset_handle;
            }
        })
    }

    async fn all_dataset_handles_paged(
        &self,
        pagination: PaginationOpts,
    ) -> Result<Vec<odf::DatasetHandle>, InternalError> {
        collect_stream_page(self.all_dataset_handles(), pagination).await
    }

    fn all_dataset_handles_by_owner_name(
        &self,
        owner_name: &odf::AccountName,
    ) -> odf::dataset::DatasetHandleStream<'_> {
        let owner_name = owner_name.clone();
        Box::pin(async_stream::try_stream! {
            use futures::TryStreamExt;
            let mut dataset_handles_stream = self.all_dataset_handles();
            while let Some(hdl) = dataset_handles_stream.try_next().await? {
                match self.tenancy_config.as_ref() {
                    TenancyConfig::MultiTenant => {
                        if hdl.account.name == owner_name {
                            yield hdl;
                        }
                    }
                    TenancyConfig::SingleTenant => {
                        yield hdl;
                    }
                }

            }
        })
    }

    async fn all_dataset_handles_by_owner_name_paged(
        &self,
        owner_name: &odf::AccountName,
        pagination: PaginationOpts,
    ) -> Result<Vec<odf::DatasetHandle>, InternalError> {
        collect_stream_page(
            self.all_dataset_handles_by_owner_name(owner_name),
            pagination,
        )
        .await
    }

    fn all_dataset_handles_by_owner_id(
        &self,
        owner_id: &odf::AccountID,
    ) -> odf::dataset::DatasetHandleStream<'_> {
        let owner_id = owner_id.clone();

        Box::pin(async_stream::try_stream! {
            use futures::TryStreamExt;
            let mut dataset_ids_stream = self.dataset_storage_unit.stored_dataset_ids();
            while let Some(dataset_id) = dataset_ids_stream.try_next().await? {
                let dataset_handle = self
                    .resolve_dataset_handle_by_id(&dataset_id)
                    .await
                    .int_err()?;

                let maybe_owned_dataset_handle = match self.tenancy_config.as_ref() {
                    TenancyConfig::SingleTenant => Some(dataset_handle),
                    // Storage keeps no owners: the principal's own datasets are all of them
                    TenancyConfig::MultiTenant => match self.principal.as_ref() {
                        Principal::User(account_handle) if account_handle.did == owner_id => {
                            Some(dataset_handle)
                        }
                        Principal::User(_) | Principal::Node | Principal::Anonymous => None,
                    },
                };

                if let Some(dataset_handle) = maybe_owned_dataset_handle {
                    yield dataset_handle;
                }
            }
        })
    }

    async fn all_dataset_handles_by_owner_id_paged(
        &self,
        owner_id: &odf::AccountID,
        pagination: PaginationOpts,
    ) -> Result<Vec<odf::DatasetHandle>, InternalError> {
        collect_stream_page(self.all_dataset_handles_by_owner_id(owner_id), pagination).await
    }

    async fn resolve_multiple_dataset_handles_by_ids(
        &self,
        dataset_ids: &[Cow<odf::DatasetID>],
    ) -> Result<DatasetHandlesResolution, GetMultipleDatasetsError> {
        use odf::dataset::DatasetHandleResolver;

        let mut res: DatasetHandlesResolution = Default::default();

        for dataset_id in dataset_ids {
            let dataset_ref = dataset_id.as_local_ref();
            let resolve_res = self.resolve_dataset_handle_by_ref(&dataset_ref).await;
            match resolve_res {
                Ok(hdl) => res.resolved_handles.push(hdl),
                Err(e) => res
                    .unresolved_datasets
                    .push((dataset_id.as_ref().clone(), e)),
            }
        }

        Ok(res)
    }

    async fn get_dataset_by_handle(&self, dataset_handle: &odf::DatasetHandle) -> ResolvedDataset {
        // Get dataset from storage unit
        let dataset = self
            .dataset_storage_unit
            .get_stored_dataset_by_id(&dataset_handle.did)
            .await
            .unwrap();

        ResolvedDataset::new(dataset, dataset_handle.clone())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
