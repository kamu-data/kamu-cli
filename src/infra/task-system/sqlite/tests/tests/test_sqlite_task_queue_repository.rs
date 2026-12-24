// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use database_common::SqliteTransactionManager;
use database_common_macros::{database_concurrent_transactions_test, database_transactional_test};
use dill::{Catalog, CatalogBuilder};
use kamu_task_system_sqlite::{SqliteTaskQueueRepository, SqliteTaskWorkerWakeupSource};
use kamu_wakeup_listener_sqlite::SqlitePollingHub;
use sqlx::SqlitePool;
use wakeup_listener::{WakeupListenerConfig, WakeupListenerMetrics};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_queue_empty,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_enqueue_returns_unclaimed_entry,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_enqueue_same_task_twice,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_claim_sets_claim,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_claim_in_enqueue_order,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_claim_only_own_kind,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_claim_head_of_line_within_key,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_claim_other_keys_and_keyless_entries,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_claim_skips_skipped_entries,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_verify_claim,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_requeue_keeps_place,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_stale_claim_token,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_list_claimed_by_kind,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_complete_deletes_entry,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_remove,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_remove_head_releases_key,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_stats,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_wakeups_per_kind,
    harness = SqliteTaskQueueRepositoryHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(sqlite)]
#[test_log::test(sqlx::test(migrations = "../../../../migrations/sqlite"))]
async fn test_verify_claim_after_a_concurrent_write(pool: SqlitePool) {
    // As in a workspace: a reader does not block writers
    sqlx::query("PRAGMA journal_mode = WAL")
        .execute(&pool)
        .await
        .unwrap();
    let harness = SqliteTaskQueueRepositoryHarness::new(pool);

    kamu_task_system_repo_tests::test_verify_claim_after_a_concurrent_write(&harness.catalog).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct SqliteTaskQueueRepositoryHarness {
    catalog: Catalog,
}

impl SqliteTaskQueueRepositoryHarness {
    pub fn new(sqlite_pool: SqlitePool) -> Self {
        let mut catalog_builder = CatalogBuilder::new();
        catalog_builder.add_value(sqlite_pool);
        catalog_builder.add::<SqliteTransactionManager>();
        catalog_builder.add::<SqliteTaskQueueRepository>();
        catalog_builder.add::<SqliteTaskWorkerWakeupSource>();
        catalog_builder.add::<SqlitePollingHub>();
        catalog_builder.add::<WakeupListenerMetrics>();
        // Polling backoff capped well below the wait timeout, so a change is
        // always noticed within one wait
        catalog_builder.add_value(WakeupListenerConfig {
            min_debounce_interval: Duration::from_millis(20),
            max_listening_timeout: Duration::from_millis(100),
        });

        Self {
            catalog: catalog_builder.build(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
