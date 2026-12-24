// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::{component, interface};
use internal_error::*;
use kamu_accounts::Principal;
use kamu_datasets::{
    CreateDatasetError,
    CreateDatasetResult,
    CreateDatasetUseCase,
    CreateDatasetUseCaseOptions,
    DatasetEntry,
    ResolvedDataset,
};

use crate::utils::CreateDatasetUseCaseHelper;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn CreateDatasetUseCase)]
pub struct CreateDatasetUseCaseImpl {
    principal: Arc<Principal>,
    create_helper: Arc<CreateDatasetUseCaseHelper>,

    // TODO: Rebac is here temporarily - using Lazy to avoid modifying all tests
    rebac_svc: dill::Lazy<Arc<dyn kamu_auth_rebac::RebacService>>,
}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl CreateDatasetUseCase for CreateDatasetUseCaseImpl {
    #[tracing::instrument(level = "info", name = CreateDatasetUseCaseImpl_execute, skip_all, fields(dataset_alias))]
    async fn execute(
        &self,
        dataset_alias: &odf::DatasetAlias,
        seed_block: odf::MetadataBlockTyped<odf::metadata::Seed>,
        options: CreateDatasetUseCaseOptions,
    ) -> Result<CreateDatasetResult, CreateDatasetError> {
        tracing::info!(
            ?seed_block,
            ?options,
            "Initiating creation of dataset from seed block"
        );

        let principal_account =
            CreateDatasetUseCaseHelper::principal_owner_account(&self.principal)?;

        // Resolve target account and full alias of the dataset
        let account_handle = self
            .create_helper
            .resolve_target_account(dataset_alias, principal_account)?;

        let dataset_handle = odf::DatasetHandle::new(
            account_handle,
            DatasetEntry::generate_resource_id(),
            seed_block.event.dataset_id.clone(),
            dataset_alias.dataset_name.clone(),
            seed_block.event.dataset_kind,
        );

        // Dataset entry goes first, this guarantees name collision check
        let dataset_handle = self
            .create_helper
            .create_dataset_entry(dataset_handle)
            .await?;

        // Make storage level dataset (no HEAD yet)
        let store_result = self
            .create_helper
            .store_dataset(
                &dataset_handle.alias(),
                seed_block,
                odf::dataset::StoreDatasetOpts {
                    seed_block_bytes: options.seed_block_bytes,
                },
            )
            .await?;

        // Set initial dataset HEAD
        let initial_head = options
            .initial_head
            .unwrap_or_else(|| store_result.last_block_hash.clone());
        self.create_helper
            .set_created_head(
                ResolvedDataset::new(store_result.dataset.clone(), dataset_handle.clone()),
                &initial_head,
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

        Ok(CreateDatasetResult {
            handle: dataset_handle,
            dataset: store_result.dataset,
            head: initial_head,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
