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
use kamu_task_system_sqlite::{SqliteTaskEventStore, SqliteTaskQueueWakeupSource};
use kamu_wakeup_listener_sqlite::SqlitePollingHub;
use sqlx::SqlitePool;
use wakeup_listener::{WakeupListenerConfig, WakeupListenerMetrics};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_empty,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_get_streams,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_get_events_with_windowing,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_get_events_by_tasks,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_get_dataset_tasks,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_try_get_queued_single_task,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_try_get_queued_multiple_tasks,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_get_running_tasks,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_task_status_on_cancellation,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_concurrent_modification,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_event_store_save_events_multi,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = sqlite,
    fixture =
        kamu_task_system_repo_tests::test_event_store_save_events_multi_concurrent_modification,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = sqlite,
    fixture = kamu_task_system_repo_tests::test_wakes_up_only_when_task_is_queued,
    harness = SqliteTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct SqliteTaskSystemEventStoreHarness {
    catalog: Catalog,
}

impl SqliteTaskSystemEventStoreHarness {
    pub fn new(sqlite_pool: SqlitePool) -> Self {
        // Initialize catalog with predefined SQLite pool
        let mut catalog_builder = CatalogBuilder::new();
        catalog_builder.add_value(sqlite_pool);
        catalog_builder.add::<SqliteTransactionManager>();
        catalog_builder.add::<SqliteTaskEventStore>();
        catalog_builder.add::<SqliteTaskQueueWakeupSource>();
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
