// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::Arc;

use init_on_startup::{InitOnStartup, InitOnStartupMeta};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::{
    AccountService,
    DEFAULT_ACCOUNT_NAME,
    GetAccountByNameError,
    JOB_KAMU_ACCOUNTS_PREDEFINED_ACCOUNTS_REGISTRATOR,
};
use kamu_datasets::{
    DatasetEntry,
    DatasetEntryRepository,
    JOB_KAMU_DATASETS_DATASET_ENTRY_INDEXER,
};
use messaging_outbox::JOB_MESSAGING_OUTBOX_STARTUP;
use odf::DatasetHandle;
use time_source::SystemTimeSource;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct DatasetEntryIndexer {
    dataset_entry_repo: dill::Lazy<Arc<dyn DatasetEntryRepository>>,
    time_source: Arc<dyn SystemTimeSource>,
    dataset_storage_unit: Arc<dyn odf::DatasetStorageUnit>, /* Note: potentially we will have
                                                             * multiple */
    account_service: Arc<dyn AccountService>,
}

#[dill::component(pub)]
#[dill::interface(dyn InitOnStartup)]
#[dill::meta(InitOnStartupMeta {
    job_name: JOB_KAMU_DATASETS_DATASET_ENTRY_INDEXER,
    depends_on: &[
        JOB_MESSAGING_OUTBOX_STARTUP,
        JOB_KAMU_ACCOUNTS_PREDEFINED_ACCOUNTS_REGISTRATOR,
    ],
    requires_transaction: true,
})]
impl DatasetEntryIndexer {
    pub fn new(
        dataset_entry_repo: dill::Lazy<Arc<dyn DatasetEntryRepository>>,
        time_source: Arc<dyn SystemTimeSource>,
        dataset_storage_unit: Arc<dyn odf::DatasetStorageUnit>,
        account_service: Arc<dyn AccountService>,
    ) -> Self {
        Self {
            dataset_entry_repo,
            time_source,
            dataset_storage_unit,
            account_service,
        }
    }

    async fn has_datasets_indexed(&self) -> Result<bool, InternalError> {
        let stored_dataset_entries_count = self
            .dataset_entry_repo
            .get()
            .unwrap()
            .dataset_entries_count()
            .await
            .int_err()?;

        Ok(stored_dataset_entries_count > 0)
    }

    #[tracing::instrument(
        level = "info",
        skip_all,
        name = "DatasetEntryIndexer::warm_up_storage_units"
    )]
    async fn warm_up_storage_units(&self) -> Result<(), InternalError> {
        // Warmup listing cache in storage units
        use futures::TryStreamExt;
        self.dataset_storage_unit
            .stored_dataset_ids()
            .try_next()
            .await
            .int_err()?;

        Ok(())
    }

    #[tracing::instrument(level = "info", skip_all, name = "DatasetEntryIndexer::index_datasets")]
    async fn index_datasets(&self) -> Result<(), InternalError> {
        use futures::TryStreamExt;

        let dataset_dids: Vec<_> = self
            .dataset_storage_unit
            .stored_dataset_ids()
            .try_collect()
            .await?;

        let mut storage_entries = Vec::with_capacity(dataset_dids.len());
        for dataset_id in dataset_dids {
            let dataset = self
                .dataset_storage_unit
                .get_stored_dataset_by_id(&dataset_id)
                .await
                .int_err()?;

            // NOTE: Using default account for datasets without an account name in aliases
            let alias = odf::dataset::read_dataset_alias(dataset.as_ref())
                .await
                .int_err()?
                .as_resolved(&DEFAULT_ACCOUNT_NAME);

            let head = dataset
                .as_metadata_chain()
                .as_uncached_ref_repo()
                .get(odf::BlockRef::Head.as_str())
                .await
                .int_err()?;

            // TODO: PERF: Avoid full metadata scan
            let mut seed_visitor = odf::dataset::SearchSeedVisitor::new();
            use odf::dataset::MetadataChainExt;
            dataset
                .as_metadata_chain()
                .accept_by_hash(&mut [&mut seed_visitor], &head)
                .await
                .int_err()?;

            let seed = seed_visitor
                .into_event()
                .unwrap_or_else(|| panic!("No Seed event in the dataset {dataset_id}"));

            storage_entries.push(StorageEntry {
                did: dataset_id,
                alias,
                kind: seed.dataset_kind,
            });
        }

        let account_handles = self.build_account_handles_mapping(&storage_entries).await?;

        for storage_entry in storage_entries {
            let Some(owner_handle) = account_handles
                .get(&storage_entry.alias.account_name)
                .cloned()
            else {
                tracing::warn!(dataset_did=%storage_entry.did, "Skipped indexing dataset due to unresolved owner");
                continue;
            };

            let dataset_entry = DatasetEntry::new(
                DatasetHandle::new(
                    owner_handle,
                    DatasetEntry::generate_resource_id(),
                    storage_entry.did,
                    storage_entry.alias.dataset_name,
                    storage_entry.kind,
                ),
                self.time_source.now(),
            );

            use tracing::Instrument;
            self.dataset_entry_repo
                .get()
                .unwrap()
                .save_dataset_entry(&dataset_entry)
                .instrument(tracing::debug_span!(
                    "Saving indexed dataset entry",
                    dataset_entry = ?dataset_entry,
                    owner_account_name = %dataset_entry.handle.account.name,
                ))
                .await
                .int_err()?;
        }

        Ok(())
    }

    async fn build_account_handles_mapping(
        &self,
        storage_entries: &[StorageEntry],
    ) -> Result<HashMap<odf::AccountName, odf::meta::auth::ResourceOwnerHandle>, InternalError>
    {
        let mut map = HashMap::new();

        for entry in storage_entries {
            let owner_name = &entry.alias.account_name;

            if map.contains_key(owner_name) {
                continue;
            }

            match self.get_dataset_owner(owner_name).await {
                Ok(owner_handle) => {
                    map.insert(owner_name.clone(), owner_handle);
                }
                Err(e) => {
                    // Log error, but don't crash
                    tracing::error!(error=?e, account_name = %owner_name, "Account unresolved by dataset indexing job");
                }
            }
        }

        Ok(map)
    }

    async fn get_dataset_owner(
        &self,
        account_name: &odf::AccountName,
    ) -> Result<odf::meta::auth::ResourceOwnerHandle, GetAccountByNameError> {
        let account = self
            .account_service
            .get_account_by_name(account_name)
            .await?;

        tracing::debug!(account_id=%account.id, account_name=%account_name, "Account resolved by dataset indexing job");
        Ok(account.into())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Helper that contains dataset identity information in storage before we can construct a handle
#[derive(Debug)]
struct StorageEntry {
    did: odf::meta::datasets::DatasetDid,
    alias: odf::DatasetAliasResolved,
    kind: odf::meta::datasets::DatasetKind,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl InitOnStartup for DatasetEntryIndexer {
    #[tracing::instrument(
        level = "debug",
        skip_all,
        name = "DatasetEntryIndexer::run_initialization"
    )]
    async fn run_initialization(&self) -> Result<(), InternalError> {
        if self.has_datasets_indexed().await? {
            tracing::debug!("Skip initialization: datasets already have indexed");

            // Still, let's warmup listing cache in storage units
            self.warm_up_storage_units().await?;

            return Ok(());
        }

        self.index_datasets().await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
