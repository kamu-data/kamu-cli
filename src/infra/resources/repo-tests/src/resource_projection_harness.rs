// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::Catalog;
use kamu_resources::{
    ResourceID,
    ResourceLabelProjectionRepository,
    ResourceOwnerProjectionRepository,
    ResourceRepository,
    ResourceTargetProjectionRepository,
};
use uuid::Uuid;

use crate::{ResourceRepositoryHarness, TEST_KIND};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The projections of resources, in the transaction of the catalog
pub(crate) struct ResourceProjectionHarness<'a> {
    catalog: &'a Catalog,
}

impl<'a> ResourceProjectionHarness<'a> {
    pub fn new(catalog: &'a Catalog) -> Self {
        Self { catalog }
    }

    /// The resource of a projection entry, which a foreign key requires to
    /// exist. What the entry points to, such as an owner or a dataset, need not
    pub async fn create_resource(&self, name: &str) -> ResourceID {
        let account = odf::ResourceOwnerHandle::new_user_seeded("test-account");
        let snapshot = ResourceRepositoryHarness::snapshot_of(&account, &TEST_KIND, name);

        self.repo::<dyn ResourceRepository>()
            .create_resource(&snapshot)
            .await
            .unwrap();

        snapshot.id
    }

    pub async fn replace_labels(&self, id: ResourceID, labels: &[(&str, &str)]) {
        self.repo::<dyn ResourceLabelProjectionRepository>()
            .replace_entries(&id, &Self::labels(labels))
            .await
            .unwrap();
    }

    pub async fn assert_labels(&self, id: ResourceID, expected: &[(&str, &str)]) {
        assert_eq!(self.find_labels(id).await, Self::labels(expected));
    }

    pub async fn find_labels(&self, id: ResourceID) -> Vec<(String, String)> {
        self.repo::<dyn ResourceLabelProjectionRepository>()
            .find_entries(&id)
            .await
            .unwrap()
    }

    /// IDs of two owners that need not exist, in the order they are found
    pub fn owner_ids() -> [ResourceID; 2] {
        let mut ids = [(); 2].map(|()| ResourceID::new(Uuid::new_v4()));
        ids.sort();
        ids
    }

    pub async fn replace_owners(&self, id: ResourceID, owner_ids: &[ResourceID]) {
        self.repo::<dyn ResourceOwnerProjectionRepository>()
            .replace_owners(&id, owner_ids)
            .await
            .unwrap();
    }

    pub async fn find_owners(&self, id: ResourceID) -> Vec<ResourceID> {
        self.repo::<dyn ResourceOwnerProjectionRepository>()
            .find_owners(&id)
            .await
            .unwrap()
    }

    pub async fn replace_target(&self, id: ResourceID, dataset_id: Option<&odf::DatasetID>) {
        self.repo::<dyn ResourceTargetProjectionRepository>()
            .replace_target(&id, dataset_id)
            .await
            .unwrap();
    }

    pub async fn find_target(&self, id: ResourceID) -> Option<odf::DatasetID> {
        self.repo::<dyn ResourceTargetProjectionRepository>()
            .find_target(&id)
            .await
            .unwrap()
    }

    fn repo<R: ?Sized + Send + Sync + 'static>(&self) -> Arc<R> {
        self.catalog.get_one::<R>().unwrap()
    }

    fn labels(labels: &[(&str, &str)]) -> Vec<(String, String)> {
        labels
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
