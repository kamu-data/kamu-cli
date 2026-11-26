// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_configuration::{Variable, VariableSetSpecInput};
use kamu_configuration_services::testing::BaseConfigurationServiceHarness;
use kamu_resources::{
    ApplyResourceAccessCheck,
    ApplyResourceAccountSource,
    ApplyResourceParams,
    ResourcePhase,
};
use kamu_resources_services::testing::BaseResourceServiceHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn make_variable_set_spec(
    entries: impl IntoIterator<Item = (&'static str, &'static str)>,
) -> VariableSetSpecInput {
    VariableSetSpecInput::new(odf::metadata::config::VariableSetSpecInput {
        variables: odf::metadata::config::Variables {
            entries: entries
                .into_iter()
                .map(|(name, value)| {
                    (
                        name.to_string(),
                        Variable {
                            value: value.to_string(),
                        },
                    )
                })
                .collect(),
        },
    })
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reconcile_variable_set_populates_projection_entries() {
    let harness = BaseConfigurationServiceHarness::new();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");

    let spec = make_variable_set_spec([("DB_HOST", "localhost"), ("DB_PORT", "5432")]);

    let decision = harness
        .apply_variable_use_case()
        .apply(ApplyResourceParams {
            account_source: ApplyResourceAccountSource::Manifest,
            access_check: ApplyResourceAccessCheck::ByGuard,
            id: None,
            headers: BaseResourceServiceHarness::make_headers_input(account_handle, "test-vars")
                .into(),
            spec,
            provenance: BaseResourceServiceHarness::make_provenance(),
        })
        .await
        .unwrap();
    harness.settle().await;

    let applied_id = decision.expect_applied().id;

    let entries = harness
        .variable_set_projection_repo()
        .get_latest_entries(&applied_id)
        .await
        .unwrap();

    assert_eq!(entries.len(), 2, "expected 2 projection entries");

    let by_key: std::collections::HashMap<_, _> =
        entries.into_iter().map(|e| (e.key.clone(), e)).collect();

    assert_eq!(
        by_key["DB_HOST"].value, "localhost",
        "DB_HOST must carry its literal value"
    );
    assert_eq!(
        by_key["DB_PORT"].value, "5432",
        "DB_PORT must carry its literal value"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reconcile_variable_set_preserves_entry_id_across_reconciliations() {
    let harness = BaseConfigurationServiceHarness::new();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");

    let spec = make_variable_set_spec([("KEY_A", "value-a"), ("KEY_B", "value-b")]);

    // First apply — generation 0 → 1
    let decision = harness
        .apply_variable_use_case()
        .apply(ApplyResourceParams {
            account_source: ApplyResourceAccountSource::Manifest,
            access_check: ApplyResourceAccessCheck::ByGuard,
            id: None,
            headers: BaseResourceServiceHarness::make_headers_input(
                account_handle.clone(),
                "test-vars",
            )
            .into(),
            spec,
            provenance: BaseResourceServiceHarness::make_provenance(),
        })
        .await
        .unwrap();
    harness.settle().await;

    let id = decision.expect_applied().id;

    let entries_gen1 = harness
        .variable_set_projection_repo()
        .get_latest_entries(&id)
        .await
        .unwrap();
    assert_eq!(entries_gen1.len(), 2);

    let ids_gen1: std::collections::HashMap<_, _> = entries_gen1
        .iter()
        .map(|e| (e.key.clone(), (e.entry_id, e.created_at)))
        .collect();

    // Second apply — change value of KEY_A, keep KEY_B the same; generation 1 → 2
    let spec2 = make_variable_set_spec([("KEY_A", "value-a-updated"), ("KEY_B", "value-b")]);

    let decision2 = harness
        .apply_variable_use_case()
        .apply(ApplyResourceParams {
            account_source: ApplyResourceAccountSource::Manifest,
            access_check: ApplyResourceAccessCheck::ByGuard,
            id: Some(id),
            headers: BaseResourceServiceHarness::make_headers_input(
                account_handle.clone(),
                "test-vars",
            )
            .into(),
            spec: spec2,
            provenance: BaseResourceServiceHarness::make_provenance(),
        })
        .await
        .unwrap();
    harness.settle().await;

    decision2.expect_applied();

    let entries_gen2 = harness
        .variable_set_projection_repo()
        .get_latest_entries(&id)
        .await
        .unwrap();
    assert_eq!(entries_gen2.len(), 2);

    let by_key_gen2: std::collections::HashMap<_, _> =
        entries_gen2.iter().map(|e| (e.key.clone(), e)).collect();

    for key in ["KEY_A", "KEY_B"] {
        let (prev_id, prev_created_at) = ids_gen1[key];
        let entry = by_key_gen2[key];

        assert_eq!(
            entry.entry_id, prev_id,
            "entry_id for '{key}' must be preserved across reconciliations"
        );
        assert_eq!(
            entry.created_at, prev_created_at,
            "created_at for '{key}' must be preserved across reconciliations"
        );
    }

    assert_eq!(
        by_key_gen2["KEY_A"].value, "value-a-updated",
        "KEY_A value must reflect the update"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_cleanup_variable_set_removes_only_its_projection_entries() {
    let harness = BaseConfigurationServiceHarness::new();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");

    let id_deleted = harness
        .apply_variable_set(&account_handle, "vars-deleted", [("KEY", "value")])
        .await;
    let id_other = harness
        .apply_variable_set(&account_handle, "vars-other", [("KEY", "value")])
        .await;

    harness.cleanup_variable_set(&id_deleted).await;

    assert_eq!(
        harness
            .variable_set_projection_entry_count(&id_deleted)
            .await,
        0,
        "cleanup must remove the projection entries of the resource"
    );
    assert_eq!(
        harness.variable_set_projection_entry_count(&id_other).await,
        1,
        "entries of other resources must be untouched"
    );

    // Cleanup may run again after a failure
    harness.cleanup_variable_set(&id_deleted).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_requested_deletion_of_variable_set_removes_its_projection_entries() {
    let harness = BaseConfigurationServiceHarness::new();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-owner");

    let id_deleted = harness
        .apply_variable_set(&account_handle, "vars-deleted", [("KEY", "value")])
        .await;
    let id_other = harness
        .apply_variable_set(&account_handle, "vars-other", [("KEY", "value")])
        .await;

    harness
        .request_variable_sets_deletion(&account_handle.did, vec![id_deleted])
        .await;

    assert_eq!(
        harness.variable_set_phase(&id_deleted).await,
        ResourcePhase::Deleted
    );
    assert!(harness.is_deleted(&id_deleted).await);
    assert_eq!(
        harness
            .variable_set_projection_entry_count(&id_deleted)
            .await,
        0,
        "completing the deletion must remove the projection entries of the resource"
    );
    assert_eq!(
        harness.variable_set_projection_entry_count(&id_other).await,
        1,
        "entries of other resources must be untouched"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
