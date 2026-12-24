// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use bon::bon;
use chrono::{DateTime, Utc};
use kamu_accounts::{
    Account,
    AccountRepository,
    CurrentAccountSubject,
    DEFAULT_ACCOUNT_NAME,
    GetAccountByNameError,
    Principal,
};
use kamu_accounts_inmem::InMemoryAccountRepository;
use kamu_accounts_services::AccountServiceImpl;
use kamu_core::testing::ReportedHeads;
use kamu_core::{
    DidGenerator,
    DidGeneratorDefault,
    MockDidGenerator,
    RemoteAliasKind,
    RemoteAliases,
    RemoteAliasesRegistry,
    RunInfoDir,
    TenancyConfig,
};
use kamu_datasets::{CreateDatasetResult, DatasetRegistry, DatasetRegistryExt, ResolvedDataset};
use kamu_datasets_services::testing::{DatasetReferenceRace, RacingDatasetLfsBuilder};
use odf::dataset::DatasetStorageUnitLocalFs;
use odf::dataset::testing::create_test_dataset_from_snapshot;
use odf::metadata::testing::{DatasetSnapshotBuilder, MetadataFactory};
use time_source::{SystemTimeSource, SystemTimeSourceDefault, SystemTimeSourceStub};

use crate::{DatasetRegistrySoloUnitBridge, RemoteAliasesRegistryImpl};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct BaseRepoHarness {
    temp_dir: tempfile::TempDir,
    catalog: dill::Catalog,
    did_generator: Arc<dyn DidGenerator>,
    system_time_source: Arc<dyn SystemTimeSource>,
    dataset_registry: Arc<dyn DatasetRegistry>,
    dataset_storage_unit_writer: Arc<dyn odf::DatasetStorageUnitWriter>,
    account_repo: Arc<dyn AccountRepository>,
    principal: Arc<Principal>,
}

#[bon]
impl BaseRepoHarness {
    #[builder]
    pub fn new(
        tenancy_config: TenancyConfig,
        mock_did_generator: Option<MockDidGenerator>,
        current_account_subject: Option<CurrentAccountSubject>,
        /// Acting principal instead of the subject's own, e.g. `Principal::Node`
        /// for work that runs as the node
        principal: Option<Principal>,
        system_time_source_stub: Option<SystemTimeSourceStub>,
        /// Builds datasets whose chains race a concurrent writer when armed
        /// through `DatasetReferenceRace`
        #[builder(default)]
        racing_references: bool,
    ) -> Self {
        let temp_dir = tempfile::tempdir().unwrap();

        let datasets_dir = temp_dir.path().join("datasets");
        std::fs::create_dir(&datasets_dir).unwrap();

        let run_info_dir = temp_dir.path().join("run");
        std::fs::create_dir(&run_info_dir).unwrap();

        let subject = current_account_subject.unwrap_or_else(CurrentAccountSubject::new_test);

        let catalog = {
            let mut b = dill::CatalogBuilder::new();

            b.add_value(RunInfoDir::new(run_info_dir))
                .add_value(tenancy_config)
                .add_builder(DatasetStorageUnitLocalFs::builder(datasets_dir))
                .add::<DatasetRegistrySoloUnitBridge>()
                .add::<AccountServiceImpl>()
                .add::<InMemoryAccountRepository>();

            if racing_references {
                b.add_value(DatasetReferenceRace::default())
                    .add::<RacingDatasetLfsBuilder>();
            } else {
                b.add::<odf::dataset::DatasetLfsBuilderDefault>();
            }

            subject.register_acting_as(principal, &mut b);

            if let Some(mock_did_generator) = mock_did_generator {
                b.add_value(mock_did_generator)
                    .bind::<dyn DidGenerator, MockDidGenerator>();
            } else {
                b.add::<DidGeneratorDefault>();
            }

            if let Some(system_time_source_stub) = system_time_source_stub {
                b.add_value(system_time_source_stub)
                    .bind::<dyn SystemTimeSource, SystemTimeSourceStub>();
            } else {
                b.add::<SystemTimeSourceDefault>();
            }

            b.build()
        };

        Self {
            temp_dir,
            did_generator: catalog.get_one().unwrap(),
            system_time_source: catalog.get_one().unwrap(),
            dataset_registry: catalog.get_one().unwrap(),
            dataset_storage_unit_writer: catalog.get_one().unwrap(),
            account_repo: catalog.get_one().unwrap(),
            principal: catalog.get_one().unwrap(),
            catalog,
        }
    }

    pub fn catalog(&self) -> &dill::Catalog {
        &self.catalog
    }

    pub fn temp_dir_path(&self) -> &Path {
        self.temp_dir.path()
    }

    pub fn datasets_dir(&self) -> PathBuf {
        self.temp_dir.path().join("datasets")
    }

    pub fn dataset_registry(&self) -> &dyn DatasetRegistry {
        self.dataset_registry.as_ref()
    }

    pub fn dataset_storage_unit_writer(&self) -> &dyn odf::DatasetStorageUnitWriter {
        self.dataset_storage_unit_writer.as_ref()
    }

    pub fn system_time_source(&self) -> &dyn SystemTimeSource {
        self.system_time_source.as_ref()
    }

    pub async fn check_dataset_exists(
        &self,
        alias: &odf::DatasetAlias,
    ) -> Result<(), odf::DatasetRefUnresolvedError> {
        self.dataset_registry
            .get_dataset_by_ref(&alias.as_local_ref())
            .await?;
        Ok(())
    }

    /// An alias without an account, for single-tenant workspaces
    pub fn alias(name: &str) -> odf::DatasetAlias {
        odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked(name))
    }

    async fn ensure_account_exists(&self, account_name: &odf::AccountName) {
        // The registry resolves the principal's own account without a lookup
        if let Principal::User(account) = self.principal.as_ref()
            && account.name == *account_name
        {
            return;
        }

        match self.account_repo.get_account_by_name(account_name).await {
            Ok(_) => {}
            Err(GetAccountByNameError::NotFound(_)) => {
                let account = Account::test(
                    odf::AccountID::new_seeded_ed25519(account_name.as_bytes()),
                    account_name,
                );
                self.account_repo.save_account(&account).await.unwrap();
            }
            Err(GetAccountByNameError::Internal(e)) => panic!("{e}"),
        }
    }

    pub async fn create_dataset_from_snapshot(
        &self,
        snapshot: odf::DatasetSnapshot,
    ) -> CreateDatasetResult {
        // A single-tenant registry resolves an alias without an account to the default one
        let account_name = snapshot
            .name
            .account_name
            .as_ref()
            .unwrap_or(&DEFAULT_ACCOUNT_NAME);
        self.ensure_account_exists(account_name).await;

        let store_result = create_test_dataset_from_snapshot(
            self.dataset_registry.as_ref(),
            self.dataset_storage_unit_writer.as_ref(),
            snapshot,
            self.did_generator.generate_dataset_id().0,
            self.system_time_source.now(),
        )
        .await
        .unwrap();

        let resolved = self
            .dataset_registry
            .get_dataset_by_id(&store_result.did)
            .await
            .unwrap();

        CreateDatasetResult {
            handle: resolved.get_handle().clone(),
            dataset: store_result.dataset,
            head: store_result.last_block_hash,
        }
    }

    pub fn remote_ref(remote_ref: &str) -> odf::DatasetRefRemote {
        odf::DatasetRefRemote::try_from(remote_ref).unwrap()
    }

    /// A root dataset with a polling source, named without an account
    pub async fn create_root(&self, name: &str) -> odf::DatasetHandle {
        self.create_root_dataset(&Self::alias(name)).await.handle
    }

    pub async fn create_root_dataset(&self, alias: &odf::DatasetAlias) -> CreateDatasetResult {
        self.create_root_dataset_with_events(
            alias,
            vec![MetadataFactory::set_polling_source().build().into()],
        )
        .await
    }

    pub async fn create_root_dataset_with_push_source(
        &self,
        alias: &odf::DatasetAlias,
    ) -> CreateDatasetResult {
        self.create_root_dataset_with_events(
            alias,
            vec![MetadataFactory::add_push_source().build().into()],
        )
        .await
    }

    /// A root dataset polling the CSV file at `src_path`, with `city` and
    /// `population` columns and a header row
    pub async fn create_root_dataset_polling_csv(
        &self,
        alias: &odf::DatasetAlias,
        src_path: &Path,
    ) -> CreateDatasetResult {
        let source = MetadataFactory::set_polling_source()
            .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                url: url::Url::from_file_path(src_path).unwrap().to_string(),
                event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                cache: None,
                headers: None,
            }))
            .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                header: Some(true),
                schema: Some(odf::schema::DataSchema::new(vec![
                    odf::schema::DataField::string("city"),
                    odf::schema::DataField::i64("population"),
                ])),
                ..odf::metadata::ReadStepCsv::default()
            }))
            .build();

        self.create_root_dataset_with_events(alias, vec![source.into()])
            .await
    }

    pub async fn create_root_dataset_without_source(
        &self,
        alias: &odf::DatasetAlias,
    ) -> CreateDatasetResult {
        self.create_root_dataset_with_events(alias, vec![]).await
    }

    pub async fn create_root_dataset_with_events(
        &self,
        alias: &odf::DatasetAlias,
        events: Vec<odf::MetadataEvent>,
    ) -> CreateDatasetResult {
        let snapshot = events
            .into_iter()
            .fold(
                MetadataFactory::dataset_snapshot()
                    .name(alias.clone())
                    .kind(odf::DatasetKind::Root),
                DatasetSnapshotBuilder::push_event,
            )
            .build();

        self.create_dataset_from_snapshot(snapshot).await
    }

    pub async fn create_derived_dataset(
        &self,
        alias: &odf::DatasetAlias,
        input_dataset_refs: Vec<odf::DatasetRef>,
    ) -> CreateDatasetResult {
        let snapshot = MetadataFactory::dataset_snapshot()
            .name(alias.clone())
            .kind(odf::DatasetKind::Derivative)
            .push_event(
                MetadataFactory::set_transform()
                    .inputs_from_refs(input_dataset_refs)
                    .build(),
            )
            .build();

        self.create_dataset_from_snapshot(snapshot).await
    }

    /// Appends a `SetInfo` block after the current `HEAD` without moving any
    /// reference
    pub async fn append_unreferenced_block(
        &self,
        created: &CreateDatasetResult,
        description: &str,
    ) -> odf::Multihash {
        let head = self.get_head(created).await;
        self.append_unreferenced_block_after(created, &head, description)
            .await
    }

    /// Appends a block as [`Self::append_unreferenced_block`] and has
    /// `reported_heads` report the move from the current `HEAD` to it; returns
    /// the heads before and after
    pub async fn append_reported_head(
        &self,
        created: &CreateDatasetResult,
        description: &str,
        reported_heads: &ReportedHeads,
    ) -> (odf::Multihash, odf::Multihash) {
        let old_head = self.get_head(created).await;
        let new_head = self
            .append_unreferenced_block_after(created, &old_head, description)
            .await;
        reported_heads.set(&old_head, &new_head);
        (old_head, new_head)
    }

    /// Appends a `SetInfo` block after `prev` without moving any reference
    pub async fn append_unreferenced_block_after(
        &self,
        created: &CreateDatasetResult,
        prev: &odf::Multihash,
        description: &str,
    ) -> odf::Multihash {
        Self::append_unreferenced_set_info(
            created.dataset.as_metadata_chain(),
            prev,
            description,
            Some(self.system_time_source.now()),
        )
        .await
    }

    /// Appends a `SetInfo` block after `prev` without moving any reference, the
    /// way a writer that has not moved `HEAD` yet leaves it. Without
    /// `system_time` the block takes `prev`'s, which keeps the chain monotonic
    /// whatever the clock says.
    pub async fn append_unreferenced_set_info(
        chain: &dyn odf::dataset::MetadataChain,
        prev: &odf::Multihash,
        description: &str,
        system_time: Option<DateTime<Utc>>,
    ) -> odf::Multihash {
        let prev_block = chain.get_block(prev).await.unwrap();
        let block = Self::set_info_block(
            prev,
            prev_block.sequence_number,
            description,
            system_time.unwrap_or(prev_block.system_time),
        );

        chain
            .append(
                block,
                odf::dataset::AppendOpts {
                    update_ref: None,
                    ..odf::dataset::AppendOpts::default()
                },
            )
            .await
            .unwrap()
    }

    /// A `SetInfo` block following the block `prev` with
    /// `prev_sequence_number`
    pub fn set_info_block(
        prev: &odf::Multihash,
        prev_sequence_number: u64,
        description: &str,
        system_time: DateTime<Utc>,
    ) -> odf::MetadataBlock {
        MetadataFactory::metadata_block(
            MetadataFactory::set_info().description(description).build(),
        )
        .prev(prev, prev_sequence_number)
        .system_time(system_time)
        .build()
    }

    /// Gives a root dataset a schema and a block that only advances its
    /// watermark to `watermark`, so a derivative of it has something to
    /// transform without data files
    pub async fn append_schema_and_watermark(
        &self,
        created: &CreateDatasetResult,
        watermark: DateTime<Utc>,
    ) {
        let chain = created.dataset.as_metadata_chain();
        for event in [
            odf::MetadataEvent::SetDataSchema(MetadataFactory::set_data_schema().build()),
            odf::MetadataEvent::AddData(
                MetadataFactory::add_data()
                    .new_watermark(Some(watermark))
                    .build(),
            ),
        ] {
            let head = self.get_head(created).await;
            let head_block = chain.get_block(&head).await.unwrap();
            chain
                .append(
                    MetadataFactory::metadata_block(event)
                        .prev(&head, head_block.sequence_number)
                        .system_time(self.system_time_source.now())
                        .build(),
                    odf::dataset::AppendOpts::default(),
                )
                .await
                .unwrap();
        }
    }

    /// Moves `HEAD` the way a concurrent writer would
    pub async fn move_head(
        &self,
        created: &CreateDatasetResult,
        old_head: &odf::Multihash,
        new_head: &odf::Multihash,
    ) {
        created
            .dataset
            .as_metadata_chain()
            .set_ref(
                &odf::BlockRef::Head,
                Some(old_head),
                new_head,
                odf::dataset::SetRefOpts {
                    validate_block_present: true,
                },
            )
            .await
            .unwrap();
    }

    /// Appends a block after the current `HEAD` and moves `HEAD` to it, the
    /// way a concurrent writer would; returns the new `HEAD`
    pub async fn move_head_concurrently(&self, created: &CreateDatasetResult) -> odf::Multihash {
        let old_head = self.get_head(created).await;
        let new_head = self
            .append_unreferenced_block_after(created, &old_head, "concurrent")
            .await;
        self.move_head(created, &old_head, &new_head).await;
        new_head
    }

    /// Adds a remote alias to the dataset; `false` when it already has it
    pub async fn add_remote_alias(
        &self,
        target: &odf::DatasetHandle,
        remote_ref: &str,
        kind: RemoteAliasKind,
    ) -> bool {
        self.remote_aliases_of(target)
            .await
            .add(&Self::remote_ref(remote_ref), kind)
            .await
            .unwrap()
    }

    /// The stored remote aliases of the dataset
    pub async fn get_remote_aliases(
        &self,
        created: &CreateDatasetResult,
    ) -> Box<dyn RemoteAliases> {
        self.remote_aliases_of(&created.handle).await
    }

    /// The stored pull aliases of the dataset named `alias`
    pub async fn pull_aliases_of(&self, alias: &odf::DatasetAlias) -> Vec<odf::DatasetRefRemote> {
        let target = self
            .dataset_registry
            .resolve_dataset_handle_by_ref(&alias.as_local_ref())
            .await
            .unwrap();
        self.remote_aliases_of(&target)
            .await
            .get_by_kind(RemoteAliasKind::Pull)
            .cloned()
            .collect()
    }

    async fn remote_aliases_of(&self, target: &odf::DatasetHandle) -> Box<dyn RemoteAliases> {
        dill::CatalogBuilder::new_chained(&self.catalog)
            .add::<RemoteAliasesRegistryImpl>()
            .build()
            .get_one::<dyn RemoteAliasesRegistry>()
            .unwrap()
            .get_remote_aliases(target)
            .await
            .unwrap()
    }

    /// Deletes the dataset's storage, as if it was deleted after a task or
    /// pull was planned
    pub async fn delete_dataset(&self, created: &CreateDatasetResult) {
        self.dataset_storage_unit_writer
            .delete_dataset(&created.handle.did)
            .await
            .unwrap();
    }

    /// Appends a block at the current head and moves the head to it
    pub async fn append_event(&self, created: &CreateDatasetResult, event: odf::MetadataEvent) {
        let chain = created.dataset.as_metadata_chain();
        let head = self.get_head(created).await;
        let head_block = chain.get_block(&head).await.unwrap();
        chain
            .append(
                MetadataFactory::metadata_block(event)
                    .prev(&head, head_block.sequence_number)
                    .system_time(self.system_time_source.now())
                    .build(),
                odf::dataset::AppendOpts::default(),
            )
            .await
            .unwrap();
    }

    pub async fn get_head(&self, created: &CreateDatasetResult) -> odf::Multihash {
        created
            .dataset
            .as_metadata_chain()
            .resolve_ref(&odf::BlockRef::Head)
            .await
            .unwrap()
    }

    pub async fn num_blocks(&self, target: ResolvedDataset) -> usize {
        use futures::StreamExt;
        use odf::dataset::MetadataChainExt;
        target.as_metadata_chain().iter_blocks().count().await
    }

    pub fn serialize_block(
        block: &odf::MetadataBlock,
    ) -> (odf::Multihash, odf::MetadataBlockBytes) {
        let bytes = odf::storage::serialize_metadata_block(block).unwrap();

        let hash = odf::Multihash::from_digest::<sha3::Sha3_256>(
            odf::metadata::Multicodec::Sha3_256,
            &bytes,
        );

        (hash, bytes)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
