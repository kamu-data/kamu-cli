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
use kamu_task_system_postgres::{PostgresTaskEventStore, PostgresTaskQueueWakeupSource};
use kamu_wakeup_listener_postgres::PostgresNotificationHub;
use sqlx::PgPool;
use wakeup_listener::WakeupListenerMetrics;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_empty,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_get_streams,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_get_events_with_windowing,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_get_events_by_tasks,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_get_dataset_tasks,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_try_get_queued_single_task,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_try_get_queued_multiple_tasks,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_get_running_tasks,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_task_status_on_cancellation,
    harness = PostgresTaskSystemEventStoreHarness
);
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_concurrent_modification,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_event_store_save_events_multi,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_transactional_test!(
    storage = postgres,
    fixture =
        kamu_task_system_repo_tests::test_event_store_save_events_multi_concurrent_modification,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = postgres,
    fixture =
        kamu_task_system_repo_tests::test_event_store_save_events_multi_in_concurrent_transactions,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

database_concurrent_transactions_test!(
    storage = postgres,
    fixture = kamu_task_system_repo_tests::test_wakes_up_only_when_task_is_queued,
    harness = PostgresTaskSystemEventStoreHarness
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct PostgresTaskSystemEventStoreHarness {
    catalog: Catalog,
}

impl PostgresTaskSystemEventStoreHarness {
    pub fn new(pg_pool: PgPool) -> Self {
        // Initialize catalog with predefined Postgres pool
        let mut catalog_builder = CatalogBuilder::new();
        catalog_builder.add_value(pg_pool);
        catalog_builder.add::<PostgresTransactionManager>();
        catalog_builder.add::<PostgresTaskEventStore>();
        catalog_builder.add::<PostgresTaskQueueWakeupSource>();
        catalog_builder.add::<PostgresNotificationHub>();
        catalog_builder.add::<WakeupListenerMetrics>();

        Self {
            catalog: catalog_builder.build(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
