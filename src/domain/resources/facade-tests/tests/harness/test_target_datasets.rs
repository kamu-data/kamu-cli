// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::Utc;
use kamu::ReadableDatasetsLookup;
use kamu_accounts::{AccountHandle, Principal};
use kamu_core::TenancyConfig;
use kamu_datasets::{
    DatasetEntry,
    DatasetEntryRepository,
    DatasetPermissionChecker,
    MockDatasetPermissionChecker,
};
use kamu_datasets_services::DatasetEntryServiceImpl;
use kamu_resources_facade::{ListResourcesError, ResourceSearchTargets};

use super::TestAccount;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Datasets to search by: each test account owns one anyone may read and one
/// only the owner may
pub struct TestTargetDatasets;

impl TestTargetDatasets {
    pub const PUBLIC: &'static str = "public-dataset";
    pub const PRIVATE: &'static str = "private-dataset";

    pub fn register_dependencies(b: &mut dill::CatalogBuilder) {
        let mut permission_checker = MockDatasetPermissionChecker::new();
        permission_checker
            .expect_filter_datasets_allowing()
            .returning(|principal, mut handles, _| {
                let Principal::User(reader) = principal else {
                    unreachable!("only accounts search by target")
                };
                handles.retain(|handle| {
                    handle.name == Self::PUBLIC || handle.account.name == reader.name
                });
                Ok(handles)
            });

        kamu_datasets_inmem::register_dependencies(b);
        b.add::<DatasetEntryServiceImpl>()
            .add::<ReadableDatasetsLookup>()
            .add_value(TenancyConfig::MultiTenant)
            .add_value(odf::dataset::MockDatasetStorageUnit::new())
            .bind::<dyn odf::DatasetStorageUnit, odf::dataset::MockDatasetStorageUnit>()
            .add_value(permission_checker)
            .bind::<dyn DatasetPermissionChecker, MockDatasetPermissionChecker>();
    }

    pub async fn create(catalog: &dill::Catalog, owner: TestAccount, handle: &AccountHandle) {
        let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
        for name in [Self::PUBLIC, Self::PRIVATE] {
            dataset_entry_repo
                .save_dataset_entry(&DatasetEntry::new(
                    odf::DatasetHandle::new(
                        handle.clone(),
                        DatasetEntry::generate_resource_id(),
                        Self::dataset_id(owner, name),
                        odf::DatasetName::new_unchecked(name),
                        odf::DatasetKind::Root,
                    ),
                    Utc::now(),
                ))
                .await
                .unwrap();
        }
    }

    /// Looks the datasets up for the principal of `catalog`, as the callers of
    /// a facade do
    pub async fn find(
        catalog: &dill::Catalog,
        patterns: Vec<odf::DatasetRefPattern>,
    ) -> Result<ResourceSearchTargets, ListResourcesError> {
        let datasets = catalog
            .get_one::<ReadableDatasetsLookup>()
            .unwrap()
            .find(&patterns)
            .await?;
        datasets.unreadable.ensure_found()?;
        Ok(ResourceSearchTargets {
            readable: datasets.handles.into_iter().map(Into::into).collect(),
            unreadable_ids: datasets.unreadable.ids,
        })
    }

    pub fn dataset_id(owner: TestAccount, name: &str) -> odf::DatasetID {
        odf::DatasetID::new_seeded_ed25519(format!("{}/{name}", owner.name()).as_bytes())
    }

    pub fn by_id(owner: TestAccount, name: &str) -> odf::DatasetRefPattern {
        odf::DatasetRefPattern::Ref(Self::dataset_id(owner, name).as_local_ref())
    }

    /// `name` may be a pattern
    pub fn by_alias(owner: TestAccount, name: &str) -> odf::DatasetRefPattern {
        format!("{}/{name}", owner.name()).parse().unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
