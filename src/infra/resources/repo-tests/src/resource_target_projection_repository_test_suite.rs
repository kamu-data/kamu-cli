// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use database_common::testing::{in_committed_transaction, in_rolled_back_transaction};
use dill::Catalog;

use crate::ResourceProjectionHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_replace_target(catalog: &Catalog) {
    let harness = ResourceProjectionHarness::new(catalog);
    let resource = harness.create_resource("resource").await;
    let other = harness.create_resource("other").await;
    let first = odf::DatasetID::new_seeded_ed25519(b"first");
    let second = odf::DatasetID::new_seeded_ed25519(b"second");

    assert_eq!(harness.find_target(resource).await, None);

    harness.replace_target(resource, Some(&first)).await;
    harness.replace_target(other, Some(&first)).await;
    assert_eq!(harness.find_target(resource).await, Some(first.clone()));

    harness.replace_target(resource, Some(&second)).await;
    assert_eq!(harness.find_target(resource).await, Some(second));

    harness.replace_target(resource, None).await;
    assert_eq!(harness.find_target(resource).await, None);

    assert_eq!(harness.find_target(other).await, Some(first));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_rolled_back_replace_keeps_previous_target(catalog: &Catalog) {
    let target = odf::DatasetID::new_seeded_ed25519(b"target");

    let id = in_committed_transaction(catalog, |catalog| {
        let target = target.clone();
        async move {
            let harness = ResourceProjectionHarness::new(&catalog);
            let id = harness.create_resource("rolled-back-target").await;
            harness.replace_target(id, Some(&target)).await;
            id
        }
    })
    .await;

    in_rolled_back_transaction(catalog, |catalog| async move {
        let harness = ResourceProjectionHarness::new(&catalog);
        harness.replace_target(id, None).await;
    })
    .await;

    let found = in_committed_transaction(catalog, |catalog| async move {
        ResourceProjectionHarness::new(&catalog)
            .find_target(id)
            .await
    })
    .await;
    assert_eq!(found, Some(target));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
