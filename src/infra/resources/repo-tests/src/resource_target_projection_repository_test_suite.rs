// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::LazyLock;

use database_common::testing::{in_committed_transaction, in_rolled_back_transaction};
use dill::Catalog;
use kamu_resources::{ResourceID, ResourceRepository, ResourceTargetProjectionRepository, TypeUri};

use crate::make_test_snapshot;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

static TEST_KIND: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("TestKind"));

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Only the resource must exist: the index knows nothing of datasets
async fn create_test_resource(catalog: &Catalog, name: &str) -> ResourceID {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account = odf::ResourceOwnerHandle::new_test("test-account");
    let snapshot = make_test_snapshot(&account, &TEST_KIND, name);
    let id = snapshot.id;

    repo.create_resource(&snapshot).await.unwrap();

    id
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn replace_target(catalog: &Catalog, id: ResourceID, dataset_id: Option<&odf::DatasetID>) {
    catalog
        .get_one::<dyn ResourceTargetProjectionRepository>()
        .unwrap()
        .replace_target(&id, dataset_id)
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn find_target(catalog: &Catalog, id: ResourceID) -> Option<odf::DatasetID> {
    catalog
        .get_one::<dyn ResourceTargetProjectionRepository>()
        .unwrap()
        .find_target(&id)
        .await
        .unwrap()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_replace_target(catalog: &Catalog) {
    let resource = create_test_resource(catalog, "resource").await;
    let other = create_test_resource(catalog, "other").await;
    let first = odf::DatasetID::new_seeded_ed25519(b"first");
    let second = odf::DatasetID::new_seeded_ed25519(b"second");

    assert_eq!(find_target(catalog, resource).await, None);

    replace_target(catalog, resource, Some(&first)).await;
    replace_target(catalog, other, Some(&first)).await;
    assert_eq!(find_target(catalog, resource).await, Some(first.clone()));

    replace_target(catalog, resource, Some(&second)).await;
    assert_eq!(find_target(catalog, resource).await, Some(second));

    replace_target(catalog, resource, None).await;
    assert_eq!(find_target(catalog, resource).await, None);

    assert_eq!(find_target(catalog, other).await, Some(first));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_rolled_back_replace_keeps_previous_target(catalog: &Catalog) {
    let target = odf::DatasetID::new_seeded_ed25519(b"target");

    let id = in_committed_transaction(catalog, |catalog| {
        let target = target.clone();
        async move {
            let id = create_test_resource(&catalog, "rolled-back-target").await;
            replace_target(&catalog, id, Some(&target)).await;
            id
        }
    })
    .await;

    in_rolled_back_transaction(catalog, |catalog| async move {
        replace_target(&catalog, id, None).await;
    })
    .await;

    let found =
        in_committed_transaction(
            catalog,
            |catalog| async move { find_target(&catalog, id).await },
        )
        .await;
    assert_eq!(found, Some(target));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
