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

pub async fn test_no_entries_initially(catalog: &Catalog) {
    let harness = ResourceProjectionHarness::new(catalog);
    let id = harness.create_resource("no-entries").await;

    harness.assert_labels(id, &[]).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_replace_entries_then_find(catalog: &Catalog) {
    let harness = ResourceProjectionHarness::new(catalog);
    let id = harness.create_resource("replace-then-find").await;

    let labels = [("env", "prod"), ("team", "platform")];
    harness.replace_labels(id, &labels).await;

    harness.assert_labels(id, &labels).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_replace_entries_overwrites_previous_set(catalog: &Catalog) {
    let harness = ResourceProjectionHarness::new(catalog);
    let id = harness.create_resource("replace-overwrites").await;
    harness
        .replace_labels(id, &[("env", "prod"), ("team", "platform")])
        .await;

    // Changes a value, drops a key, adds a key
    let labels = [("env", "staging"), ("owner", "alice")];
    harness.replace_labels(id, &labels).await;

    harness.assert_labels(id, &labels).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_replace_entries_with_empty_slice_clears(catalog: &Catalog) {
    let harness = ResourceProjectionHarness::new(catalog);
    let id = harness.create_resource("replace-empty-clears").await;
    harness.replace_labels(id, &[("env", "prod")]).await;
    harness.assert_labels(id, &[("env", "prod")]).await;

    harness.replace_labels(id, &[]).await;

    harness.assert_labels(id, &[]).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_entries_isolated_by_resource_id(catalog: &Catalog) {
    let harness = ResourceProjectionHarness::new(catalog);
    let id_a = harness.create_resource("isolated-a").await;
    let id_b = harness.create_resource("isolated-b").await;

    harness.replace_labels(id_a, &[("env", "prod")]).await;
    harness.replace_labels(id_b, &[("env", "staging")]).await;

    harness.assert_labels(id_a, &[("env", "prod")]).await;
    harness.assert_labels(id_b, &[("env", "staging")]).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_rolled_back_replace_keeps_previous_entries(catalog: &Catalog) {
    let id = in_committed_transaction(catalog, |catalog| async move {
        let harness = ResourceProjectionHarness::new(&catalog);
        let id = harness.create_resource("rolled-back-labels").await;
        harness.replace_labels(id, &[("env", "prod")]).await;
        id
    })
    .await;

    in_rolled_back_transaction(catalog, |catalog| async move {
        ResourceProjectionHarness::new(&catalog)
            .replace_labels(id, &[])
            .await;
    })
    .await;

    in_committed_transaction(catalog, |catalog| async move {
        ResourceProjectionHarness::new(&catalog)
            .assert_labels(id, &[("env", "prod")])
            .await;
    })
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
