// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use database_common::SqliteTransactionManager;
use database_common_macros::{database_concurrent_transactions_test, database_transactional_test};
use dill::{Catalog, CatalogBuilder};
use kamu_accounts_sqlite::SqliteAccountRepository;
use kamu_resources_repo_tests::resource_repository_test_suite as resource_repo_suite;
use kamu_resources_sqlite::{
    SqliteResourceLabelProjectionRepository,
    SqliteResourceOwnerProjectionRepository,
    SqliteResourceRepository,
};
use sqlx::SqlitePool;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_no_resources_initially,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_create_and_find_resource,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture =
        resource_repo_suite::test_create_find_update_resource_with_populated_labels_annotations,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_find_resource_snapshots_by_ids,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_find_resource_handles_by_ids,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_touch_live_resources,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_find_resource_snapshots_by_schema_and_ids,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_resource_handles,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_resource_handles_exact_ids,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_resource_handles_any_type,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_resource_handles_per_row_account,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_resource_handles_per_row_labels,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_resource_handles_any_type_labels,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_resource_handles_pattern_special_characters,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_count_search_resource_handles,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_count_search_resource_handles_exact_ids,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_list_resource_snapshots_label_filtering,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_resource_handles_label_filtering,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_create_resource_duplicate_fails,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_create_resource_with_taken_id_fails,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_create_resource_duplicate_ignore_case_fails,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_update_resource,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_status_generation_round_trips,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_update_resource_wrong_event_id_fails,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_update_resource_optimistic_locking,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_update_resources,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_update_resources_wrong_event_id_fails,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_list_resource_snapshots_by_scope,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_list_resource_snapshots_with_queries,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_list_all_resource_snapshots,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_summarize_resources,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_resource_in_deletion_round_trips,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_visibility_by_deletion_state,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_name_of_resource_being_deleted_can_be_taken,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_deleted_resources_share_name_with_live_one,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_listings_with_deleted_resources_run_newest_deletion_first,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_summarize_resources_counts_deleting_and_deleted,
    harness = SqliteResourceRepositoryHarness
);

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_find_resources_due_for_purge,
    harness = SqliteResourceRepositoryHarness
);

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_purge_deadline_is_kept_apart_from_snapshot,
    harness = SqliteResourceRepositoryHarness
);

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_purge_resources,
    harness = SqliteResourceRepositoryHarness
);

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_purging_an_owner_keeps_owner_rows_of_owned_resources,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_resource_name_case_insensitive,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_account_rename_reflected_immediately_in_headers,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_deleted_account_falls_back_to_sentinel_name,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_resource_handles_partially_vacuous_scope,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_rolled_back_create_leaves_no_resource,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct SqliteResourceRepositoryHarness {
    catalog: Catalog,
}

impl SqliteResourceRepositoryHarness {
    pub fn new(sqlite_pool: SqlitePool) -> Self {
        let mut catalog_builder = CatalogBuilder::new();
        catalog_builder.add_value(sqlite_pool);
        catalog_builder.add::<SqliteTransactionManager>();
        catalog_builder.add::<SqliteResourceRepository>();
        catalog_builder.add::<SqliteResourceLabelProjectionRepository>();
        catalog_builder.add::<SqliteResourceOwnerProjectionRepository>();
        catalog_builder.add::<SqliteAccountRepository>();
        Self {
            catalog: catalog_builder.build(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_find_unsettled_resource_ids_selects_by_lifecycle,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_find_unsettled_resource_ids_pages_in_id_order,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture =
        resource_repo_suite::test_find_resource_ids_by_schema_and_label_returns_nothing_initially,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_find_resource_ids_by_schema_and_label_orders_by_created_at,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_find_resource_ids_by_schema_and_label_discriminates_schema_and_value,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_find_resource_ids_by_schema_and_label_excludes_deleted,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture =
        resource_repo_suite::test_find_resource_ids_by_schema_and_label_excludes_other_accounts,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture =
        resource_repo_suite::test_find_resource_ids_by_schema_and_label_any_account_spans_accounts,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture =
        resource_repo_suite::test_find_resource_ids_by_schema_and_label_any_account_discriminates,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_owner_references_round_trip,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = resource_repo_suite::test_search_by_owner,
    harness = SqliteResourceRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
