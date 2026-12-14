// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use database_common::PostgresTransactionManager;
use database_common_macros::{database_concurrent_transactions_test, database_transactional_test};
use dill::{Catalog, CatalogBuilder};
use kamu_task_system_postgres::{PostgresTaskQueueRepository, PostgresTaskWorkerWakeupSource};
use kamu_wakeup_listener_postgres::PostgresNotificationHub;
use sqlx::PgPool;
use wakeup_listener::WakeupListenerMetrics;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_queue_empty,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_enqueue_returns_unclaimed_entry,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_enqueue_same_task_twice,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_sets_claim,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_by_priority_then_fifo,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_only_own_kind,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_head_of_line_within_key,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_head_of_line_overrides_priority,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_other_keys_and_keyless_entries,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_skips_skipped_entries,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_verify_claim,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_requeue_keeps_place,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_stale_claim_token,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_list_claimed_by_kind,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_complete_deletes_entry,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_remove,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_remove_head_releases_key,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_stats,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_one_entry_in_concurrent_transactions,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_one_key_in_concurrent_transactions,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_claim_two_keys_in_concurrent_transactions,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_remove_while_claimed_in_concurrent_transactions,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = postgres,
    fixture =
        kamu_task_system_repo_tests::test_verify_claim_while_requeued_in_concurrent_transactions,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = postgres,
    fixture =
        kamu_task_system_repo_tests::test_requeue_after_verified_claim_in_concurrent_transactions,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_wakeups_per_kind,
    harness = PostgresTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct PostgresTaskQueueRepositoryHarness {
    catalog: Catalog,
}

impl PostgresTaskQueueRepositoryHarness {
    pub fn new(pg_pool: PgPool) -> Self {
        let mut catalog_builder = CatalogBuilder::new();
        catalog_builder.add_value(pg_pool);
        catalog_builder.add::<PostgresTransactionManager>();
        catalog_builder.add::<PostgresTaskQueueRepository>();
        catalog_builder.add::<PostgresTaskWorkerWakeupSource>();
        catalog_builder.add::<PostgresNotificationHub>();
        catalog_builder.add::<WakeupListenerMetrics>();

        Self {
            catalog: catalog_builder.build(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
