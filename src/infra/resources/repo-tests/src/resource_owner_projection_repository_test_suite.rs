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

pub async fn test_replace_owners(catalog: &Catalog) {
    let harness = ResourceProjectionHarness::new(catalog);
    let owned = harness.create_resource("owned").await;
    let other = harness.create_resource("other").await;
    let [first, second] = ResourceProjectionHarness::owner_ids();

    assert_eq!(harness.find_owners(owned).await, []);

    harness.replace_owners(owned, &[second, first]).await;
    harness.replace_owners(other, &[first]).await;
    assert_eq!(harness.find_owners(owned).await, [first, second]);

    harness.replace_owners(owned, &[second]).await;
    assert_eq!(harness.find_owners(owned).await, [second]);

    harness.replace_owners(owned, &[]).await;
    assert_eq!(harness.find_owners(owned).await, []);

    assert_eq!(harness.find_owners(other).await, [first]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_rolled_back_replace_keeps_previous_owners(catalog: &Catalog) {
    let [owner, _] = ResourceProjectionHarness::owner_ids();

    let id = in_committed_transaction(catalog, |catalog| async move {
        let harness = ResourceProjectionHarness::new(&catalog);
        let id = harness.create_resource("rolled-back-owners").await;
        harness.replace_owners(id, &[owner]).await;
        id
    })
    .await;

    in_rolled_back_transaction(catalog, |catalog| async move {
        let harness = ResourceProjectionHarness::new(&catalog);
        harness.replace_owners(id, &[]).await;
    })
    .await;

    let owners = in_committed_transaction(catalog, |catalog| async move {
        ResourceProjectionHarness::new(&catalog)
            .find_owners(id)
            .await
    })
    .await;
    assert_eq!(owners, [owner]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
