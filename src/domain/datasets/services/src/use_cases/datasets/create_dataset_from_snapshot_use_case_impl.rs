// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::*;
use kamu_accounts::{
    DidEntity,
    DidSecretEncryptionConfig,
    DidSecretKey,
    DidSecretKeyRepository,
    Principal,
};
use kamu_core::DidGenerator;
use kamu_datasets::{
    CreateDatasetFromSnapshotError,
    CreateDatasetFromSnapshotUseCase,
    CreateDatasetResult,
    CreateDatasetUseCaseOptions,
    DatasetEntry,
    DatasetRegistry,
    ResolvedDataset,
};
use secrecy::{ExposeSecret, SecretString};
use time_source::SystemTimeSource;

use crate::utils::CreateDatasetUseCaseHelper;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct CreateDatasetFromSnapshotUseCaseImpl {
    principal: Arc<Principal>,
    system_time_source: Arc<dyn SystemTimeSource>,
    did_generator: Arc<dyn DidGenerator>,
    dataset_registry: Arc<dyn DatasetRegistry>,
    create_helper: Arc<CreateDatasetUseCaseHelper>,
    did_secret_encryption_key: Option<SecretString>,
    did_secret_key_repo: Arc<dyn DidSecretKeyRepository>,

    // TODO: Rebac is here temporarily - using Lazy to avoid modifying all tests
    rebac_svc: dill::Lazy<Arc<dyn kamu_auth_rebac::RebacService>>,
}

#[dill::component(pub)]
#[dill::interface(dyn CreateDatasetFromSnapshotUseCase)]
impl CreateDatasetFromSnapshotUseCaseImpl {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "dill passes injected dependencies by value"
    )]
    pub fn new(
        principal: Arc<Principal>,
        system_time_source: Arc<dyn SystemTimeSource>,
        did_generator: Arc<dyn DidGenerator>,
        dataset_registry: Arc<dyn DatasetRegistry>,
        create_helper: Arc<CreateDatasetUseCaseHelper>,
        did_secret_encryption_config: Arc<DidSecretEncryptionConfig>,
        did_secret_key_repo: Arc<dyn DidSecretKeyRepository>,
        rebac_svc: dill::Lazy<Arc<dyn kamu_auth_rebac::RebacService>>,
    ) -> Self {
        Self {
            principal,
            system_time_source,
            did_generator,
            dataset_registry,
            create_helper,
            did_secret_encryption_key: did_secret_encryption_config
                .encryption_key
                .as_ref()
                .map(|encryption_key| SecretString::from(encryption_key.clone())),
            did_secret_key_repo,
            rebac_svc,
        }
    }
}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl CreateDatasetFromSnapshotUseCase for CreateDatasetFromSnapshotUseCaseImpl {
    #[tracing::instrument(level = "info", name = CreateDatasetFromSnapshotUseCaseImpl_execute, skip_all)]
    async fn execute(
        &self,
        mut snapshot: odf::DatasetSnapshot,
        options: CreateDatasetUseCaseOptions,
    ) -> Result<CreateDatasetResult, CreateDatasetFromSnapshotError> {
        tracing::info!(
            ?snapshot,
            ?options,
            "Initiating creation of dataset from snapshot"
        );

        let principal_account =
            CreateDatasetUseCaseHelper::principal_owner_account(&self.principal)?;

        // Validate / resolve metadata events from the snapshot
        odf::dataset::normalize_and_validate_dataset_snapshot(
            self.dataset_registry.as_ref(),
            &mut snapshot,
        )
        .await?;

        // Resolve a target account and full alias of the dataset
        let account_handle = self
            .create_helper
            .resolve_target_account(&snapshot.name, principal_account)?;

        let (dataset_did, dataset_key) = self.did_generator.generate_dataset_id();
        // Make a seed block
        let system_time = self.system_time_source.now();
        let seed_block =
            odf::dataset::make_seed_block(dataset_did.clone(), snapshot.kind, system_time);

        let dataset_handle = odf::DatasetHandle::new(
            account_handle,
            DatasetEntry::generate_resource_id(),
            dataset_did,
            snapshot.name.dataset_name,
            snapshot.kind,
        );

        // Dataset entry goes first, this guarantees name collision check
        let dataset_handle = self
            .create_helper
            .create_dataset_entry(dataset_handle)
            .await?;

        if let Some(did_secret_encryption_key) = &self.did_secret_encryption_key {
            let dataset_did_secret_key =
                DidSecretKey::try_new(&dataset_key, did_secret_encryption_key.expose_secret())
                    .int_err()?;

            // Note: principal and target might be two different accounts, but we use the principal
            // here as the creator of the key
            self.did_secret_key_repo
                .save_did_secret_key(
                    &DidEntity::new_dataset(dataset_handle.did.to_string()),
                    &dataset_did_secret_key,
                )
                .await
                .int_err()?;
        }

        // Make a storage level dataset (no HEAD yet)
        let store_result = self
            .create_helper
            .store_dataset(
                &dataset_handle.alias(),
                seed_block,
                odf::dataset::StoreDatasetOpts {
                    seed_block_bytes: None,
                },
            )
            .await?;

        // Append snapshot metadata
        let append_result = odf::dataset::append_snapshot_metadata_to_dataset(
            snapshot.metadata,
            store_result.dataset.as_ref(),
            &store_result.last_block_hash,
            system_time,
        )
        .await?;

        // TODO: HACK: SEC: When creating a dataset under another account we currently
        // give the principal a "maintainer" role on it. In future this should be refactored
        // into organization-level permissions.
        //
        // See: https://github.com/kamu-data/kamu-node/issues/233
        if dataset_handle.account.did != principal_account.did {
            let _ = self
                .rebac_svc
                .get()
                .int_err()?
                .set_account_dataset_relation(
                    &principal_account.did,
                    kamu_auth_rebac::AccountToDatasetRelation::Maintainer,
                    &store_result.did,
                )
                .await
                .int_err()?;
        }

        // Notify interested parties the dataset was created
        self.create_helper
            .notify_dataset_created(&dataset_handle, options.dataset_visibility)
            .await?;

        // Set initial dataset HEAD
        self.create_helper
            .set_created_head(
                ResolvedDataset::new(store_result.dataset.clone(), dataset_handle.clone()),
                &append_result.proposed_head,
            )
            .await?;

        Ok(CreateDatasetResult {
            head: append_result.proposed_head,
            dataset: store_result.dataset,
            handle: dataset_handle,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
