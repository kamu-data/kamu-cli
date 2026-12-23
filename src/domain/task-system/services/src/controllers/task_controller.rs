// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use database_common::transaction;
use event_sourcing::{EventStore, LoadError};
use init_on_startup::{InitOnStartup, InitOnStartupMeta};
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_accounts::{AccountHandle, Principal};
use kamu_resources::{
    CreationProvenance,
    DeclarativeResourceState,
    MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    ManagedResource,
    NODE_RESOURCE_OWNER,
    ResourceController,
    ResourceID,
    ResourceLifecycleMessage,
    ResourceLifecycleMessageStatusUpdated,
    ResourceLifecycleService,
    ResourceSchemaProvider,
    ResourceVersion,
};
use kamu_resources_services::{ConflictRetry, ResourceProcessingError, UnsettledResourcesScan};
use kamu_task_system::{
    TaskExecutionIdentity,
    TaskLifecycleConditions,
    TaskResource,
    TaskResourceReconcileError,
    TaskResourceState,
};
use messaging_outbox::{
    InitialConsumerBoundary,
    JOB_MESSAGING_OUTBOX_STARTUP,
    MessageConsumer,
    MessageConsumerMeta,
    MessageConsumerT,
    MessageConsumptionMode,
};
use time_source::SystemTimeSource;

use crate::{TaskKindRegistry, TaskQueueError, TaskQueueService, TaskWorkerRegistry};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const TASK_CONTROLLER_NAME: &str = "dev.kamu.domain.task-system.TaskController";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The main lifecycle controller of `Task`: admits an applied task into the
/// queue or rejects it, cancels it when its deletion is requested, and
/// completes the deletion of a finished one.
///
/// Workers write the status of tasks too, so it reacts only to the messages
/// that can give it work: `Applied`, `DeletionRequested`, and a status update
/// that finished a task. Every other status update, its own included, is
/// ignored, so a recorded failure is never retried by its own echo.
#[dill::component(pub)]
#[dill::interface(dyn ResourceController)]
#[dill::interface(dyn MessageConsumer)]
#[dill::interface(dyn MessageConsumerT<ResourceLifecycleMessage>)]
#[dill::interface(dyn InitOnStartup)]
#[dill::meta(MessageConsumerMeta {
    consumer_name: TASK_CONTROLLER_NAME,
    feeding_producers: &[MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE],
    consumption_mode: MessageConsumptionMode::TransactionalSelfManaged,
    initial_consumer_boundary: InitialConsumerBoundary::Latest,
})]
#[dill::meta(InitOnStartupMeta {
    job_name: TASK_CONTROLLER_NAME,
    depends_on: &[JOB_MESSAGING_OUTBOX_STARTUP],
    requires_transaction: false,
})]
pub struct TaskController {
    catalog: dill::Catalog,
    task_worker_registry: Arc<TaskWorkerRegistry>,
    time_source: Arc<dyn SystemTimeSource>,
}

impl MessageConsumer for TaskController {}

#[async_trait::async_trait]
impl MessageConsumerT<ResourceLifecycleMessage> for TaskController {
    #[tracing::instrument(level = "debug", skip_all, name = "TaskController::consume_message")]
    async fn consume_message(
        &self,
        _target_catalog: &dill::Catalog,
        message: &ResourceLifecycleMessage,
    ) -> Result<(), InternalError> {
        match message {
            ResourceLifecycleMessage::Applied(_)
            | ResourceLifecycleMessage::DeletionRequested(_) => {}
            ResourceLifecycleMessage::StatusUpdated(updated) => {
                if !Self::finishes_task(updated) {
                    return Ok(());
                }
            }
            ResourceLifecycleMessage::Deleted(_) | ResourceLifecycleMessage::Purged(_) => {
                return Ok(());
            }
        }

        for id in message.resource_ids_to_process(TaskResource::type_uri()) {
            self.process(&id).await?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl InitOnStartup for TaskController {
    #[tracing::instrument(level = "debug", skip_all, name = "TaskController::run_initialization")]
    async fn run_initialization(&self) -> Result<(), InternalError> {
        UnsettledResourcesScan::new(self.catalog.clone(), TaskResource::type_uri().clone())
            .run(self)
            .await
    }
}

#[async_trait::async_trait]
impl ResourceController for TaskController {
    async fn process(&self, id: &ResourceID) -> Result<(), InternalError> {
        ConflictRetry::run(id, || self.process_step(*id)).await
    }
}

impl TaskController {
    /// Whether the update finished a task, such as a worker recording the
    /// outcome of a task whose deletion waits for it
    fn finishes_task(updated: &ResourceLifecycleMessageStatusUpdated) -> bool {
        use odf::metadata::tasks::TaskStatus as S;

        matches!(updated.changed_condition::<S>(), Some(Ok(S::Finished)))
    }

    async fn process_step(&self, id: ResourceID) -> Result<(), ResourceProcessingError> {
        let task = transaction!(
            |event_store: Arc<dyn EventStore<TaskResourceState>>| -> Result<_, InternalError> {
                match TaskResource::load(&id, event_store.as_ref()).await {
                    Ok(task) => Ok(Some(task)),
                    // Purged since the message naming it was posted
                    Err(LoadError::NotFound(_)) => Ok(None),
                    Err(e @ (LoadError::ProjectionError(_) | LoadError::Internal(_))) => {
                        Err(e.int_err())
                    }
                }
            }
        )?;
        let Some(task) = task else {
            return Ok(());
        };

        let outcome = if task.needs_cleanup() {
            self.process_deletion(task.as_ref()).await
        } else if task.needs_reconciliation() {
            self.process_reconciliation(id).await
        } else {
            Ok(())
        };
        match outcome {
            Ok(()) => Ok(()),
            // The controller changes only unclaimed entries
            Err(TaskQueueError::Interrupted | TaskQueueError::ClaimLost) => {
                Err(ResourceProcessingError::Interrupted)
            }
            Err(TaskQueueError::Internal(err)) => Err(err.into()),
        }
    }

    /// Cancels a task that has not finished, unless a worker runs it: the
    /// worker records its outcome, and that update brings the task back here
    async fn process_deletion(&self, task: &TaskResourceState) -> Result<(), TaskQueueError> {
        use odf::metadata::tasks::TaskStatus as S;

        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        match conditions.status {
            S::Running => Ok(()),
            S::Pending | S::Queued => {
                let now = self.time_source.now();
                transaction!(|lifecycle_service: Arc<
                    dyn ResourceLifecycleService<TaskResource>,
                >,
                              task_queue_service: Arc<TaskQueueService>|
                 -> Result<_, TaskQueueError> {
                    let cancelled = task_queue_service.cancel(task, now).await?;
                    Self::complete_deletion(lifecycle_service.as_ref(), &cancelled).await
                })
            }
            S::Finished => {
                transaction!(|lifecycle_service: Arc<
                    dyn ResourceLifecycleService<TaskResource>,
                >|
                 -> Result<_, TaskQueueError> {
                    Self::complete_deletion(lifecycle_service.as_ref(), task).await
                })
            }
        }
    }

    async fn complete_deletion(
        lifecycle_service: &dyn ResourceLifecycleService<TaskResource>,
        task: &TaskResourceState,
    ) -> Result<(), TaskQueueError> {
        // `None` when it was completed meanwhile
        lifecycle_service
            .complete_deletion(task.id(), Some(task.headers().status_generation))
            .await?;
        Ok(())
    }

    /// Admits or rejects a task still `Pending`. For a task past it, such as
    /// after a label edit, only records the generation as reconciled
    async fn process_reconciliation(&self, id: ResourceID) -> Result<(), TaskQueueError> {
        use odf::metadata::tasks::TaskStatus as S;

        // 1: Start, committed before admission, the point a restart resumes from
        let started = transaction!(|lifecycle_service: Arc<
            dyn ResourceLifecycleService<TaskResource>,
        >|
         -> Result<_, TaskQueueError> {
            Ok(lifecycle_service.begin_reconciliation(&id, None).await?)
        })?;
        let Some(started) = started else {
            return Ok(());
        };
        let version = ResourceVersion::from(started.headers());
        let conditions = TaskLifecycleConditions::read(&started.status().conditions)?;

        // 2: Admit, reject, or only record the generation
        let decision = match conditions.status {
            S::Pending => self.decide_admission(&started)?,
            S::Queued | S::Running | S::Finished => AdmissionDecision::AlreadyAdmitted,
        };
        let now = self.time_source.now();
        transaction!(
            |lifecycle_service: Arc<dyn ResourceLifecycleService<TaskResource>>,
             task_queue_service: Arc<TaskQueueService>,
             task_kind_registry: Arc<TaskKindRegistry>|
             -> Result<_, TaskQueueError> {
                match decision {
                    AdmissionDecision::AlreadyAdmitted => {
                        lifecycle_service
                            .complete_reconciliation(&id, version)
                            .await?;
                    }
                    AdmissionDecision::Admit(identity) => {
                        let concurrency_key = task_kind_registry
                            .get(started.spec().kind())
                            .and_then(|kind| kind.concurrency_key(started.spec()));
                        let queued = task_queue_service
                            .enqueue(&started, identity, concurrency_key, now)
                            .await?;
                        lifecycle_service
                            .complete_reconciliation(&id, ResourceVersion::from(queued.headers()))
                            .await?;
                    }
                    AdmissionDecision::Reject(error) => {
                        task_queue_service.reject(&started, &error, now).await?;
                    }
                }
                Ok(())
            }
        )
    }

    fn decide_admission(
        &self,
        task: &TaskResourceState,
    ) -> Result<AdmissionDecision, InternalError> {
        let spec = task.spec();
        if !self.task_worker_registry.serves(&spec.task_kind()) {
            return Ok(AdmissionDecision::Reject(
                TaskResourceReconcileError::UnsupportedKind {
                    task_kind: spec.kind().to_string(),
                },
            ));
        }

        let provenance = CreationProvenance::from_conditions(&task.status().conditions)?
            .ok_or_else(|| {
                InternalError::new(format!("Task {} has no creation provenance", task.id()))
            })?;
        let principal = if provenance.is_internal() {
            Self::owner_principal(&task.headers().account)
                .handle()
                .int_err()?
        } else {
            provenance.principal
        };
        Ok(AdmissionDecision::Admit(TaskExecutionIdentity {
            principal,
        }))
    }

    /// The node creates tasks for others, such as those of a flow: each runs as
    /// the account it was created in, and only the node's own as the node
    fn owner_principal(owner: &odf::ResourceOwnerHandle) -> Principal {
        if owner.did == NODE_RESOURCE_OWNER.did {
            Principal::Node
        } else {
            Principal::User(AccountHandle {
                id: owner.id,
                did: owner.did.clone(),
                name: owner.name.clone(),
            })
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

enum AdmissionDecision {
    Admit(TaskExecutionIdentity),
    Reject(TaskResourceReconcileError),
    /// Past `Pending`: only the generation is recorded as reconciled
    AlreadyAdmitted,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
