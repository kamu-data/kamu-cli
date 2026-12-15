// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use database_common::PostgresTransactionManager;
use database_common::testing::in_committed_transaction;
use dill::{Catalog, CatalogBuilder};
use kamu_accounts::Principal;
use kamu_resources::{
    CreationOrigin,
    CreationProvenance,
    EventSourcedResource,
    ResourceAnnotations,
    ResourceHeadersInput,
    ResourceLabels,
    ResourceName,
    ResourceRetentionConfig,
};
use kamu_resources_services::testing::ResourcePersistenceService;
use kamu_task_system::*;
use kamu_task_system_postgres::PostgresTaskQueueRepository;
use kamu_task_system_services::{
    TaskQueueTransitionError,
    TaskQueueTransitions,
    register_task_resource_dependencies,
};
use messaging_outbox::{DummyOutboxImpl, Outbox};
use sqlx::PgPool;
use time_source::SystemTimeSourceDefault;
use uuid::Uuid;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(database, postgres)]
#[test_log::test(sqlx::test(migrations = "../../../../migrations/postgres"))]
async fn test_a_claim_and_a_cancellation_of_one_task_do_not_deadlock(pg_pool: PgPool) {
    let harness = QueueTransitionsHarness::new(pg_pool);
    let task = harness.create_queued_task().await;

    let cancelled = harness.cancel_while_claiming(task).await;

    assert_matches!(cancelled, Err(TaskQueueTransitionError::Interrupted));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct QueueTransitionsHarness {
    catalog: Catalog,
}

impl QueueTransitionsHarness {
    fn new(pg_pool: PgPool) -> Self {
        let mut b = CatalogBuilder::new();
        b.add_value(pg_pool);
        b.add::<PostgresTransactionManager>();
        b.add::<PostgresTaskQueueRepository>();
        b.add::<SystemTimeSourceDefault>();
        b.add_value(DummyOutboxImpl::new())
            .bind::<dyn Outbox, DummyOutboxImpl>();
        b.add_value(ResourceRetentionConfig::default());
        kamu_resources_postgres::register_dependencies(&mut b);
        kamu_resources_services::register_dependencies(&mut b);
        register_task_resource_dependencies(&mut b);
        Self { catalog: b.build() }
    }

    async fn create_queued_task(&self) -> TaskResourceState {
        let principal = Principal::Node.handle().unwrap();
        let provenance = CreationProvenance {
            principal: principal.clone(),
            origin: CreationOrigin::Cli,
        };
        let headers = ResourceHeadersInput {
            id: None,
            account: Some(odf::ResourceOwnerHandle::new_test("admin").into()),
            name: Some(ResourceName::new_unchecked("task")),
            labels: Some(ResourceLabels {
                entries: BTreeMap::new(),
            }),
            annotations: Some(ResourceAnnotations {
                entries: BTreeMap::new(),
            }),
            owner_references: None,
        };
        let spec: TaskResourceSpecInput = serde_json::from_value(serde_json::json!({
            "kind": KamuTaskKind::Probe.uri(),
            "onNoOp": "Continue",
            "onFailure": "Fail",
            "outcome": "Success",
            "recoverable": false,
        }))
        .unwrap();
        let id = odf::ResourceID::new(Uuid::new_v4());
        let mut task =
            TaskResource::try_create(Utc::now(), id, headers, spec, &provenance).unwrap();

        Box::pin(in_committed_transaction(
            &self.catalog,
            |catalog| async move {
                catalog
                    .get_one::<dyn ResourcePersistenceService<TaskResource>>()
                    .unwrap()
                    .create(&mut task)
                    .await
                    .unwrap();
                let identity = TaskExecutionIdentity { principal };
                Self::transitions(&catalog)
                    .enqueue(&task.into(), identity, Utc::now())
                    .await
                    .unwrap()
            },
        ))
        .await
    }

    /// Cancels the queued task in a second transaction, which starts between
    /// the claim of its entry and the record of the claim in the task
    async fn cancel_while_claiming(
        &self,
        task: TaskResourceState,
    ) -> Result<(), TaskQueueTransitionError> {
        let mut cancellation = None;
        let started = &mut cancellation;
        in_committed_transaction(&self.catalog, |claiming| async move {
            let entry = claiming
                .get_one::<dyn TaskQueueRepository>()
                .unwrap()
                .claim(
                    &TaskKind::try_new("Probe").unwrap(),
                    &WorkerId::new("test"),
                    Utc::now(),
                    &[],
                )
                .await
                .unwrap()
                .unwrap();
            let entry = ClaimedTaskQueueEntry::try_from(entry).unwrap();

            *started = Some(tokio::spawn({
                let catalog = self.catalog.clone();
                async move {
                    in_committed_transaction(&catalog, |cancelling| async move {
                        Self::transitions(&cancelling)
                            .cancel_queued(&task, Utc::now())
                            .await
                            .map(|_| ())
                    })
                    .await
                }
            }));
            // Time for the cancellation to wait for the claim
            tokio::time::sleep(Duration::from_millis(200)).await;

            Self::transitions(&claiming)
                .start(&entry, Utc::now())
                .await
                .unwrap()
                .unwrap();
        })
        .await;
        cancellation.unwrap().await.unwrap()
    }

    fn transitions(catalog: &Catalog) -> Arc<TaskQueueTransitions> {
        catalog.get_one().unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
