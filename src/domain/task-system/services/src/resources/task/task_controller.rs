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
use kamu_accounts::Principal;
use kamu_resources::{
    CreationOrigin,
    CreationProvenance,
    DeclarativeResourceState,
    MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    ManagedResource,
    ResourceConditionUpdateError,
    ResourceController,
    ResourceDeletionCompletion,
    ResourceID,
    ResourceLifecycleMessage,
    ResourceLifecycleMessageConditionChange,
    ResourceLifecycleMessageStatusUpdated,
    ResourceLifecycleService,
    ResourceLifecycleTransitionError,
    ResourceSchemaProvider,
    ResourceTransitionSkipReason,
    ResourceVersion,
    TypeUri,
};
use kamu_resources_services::{ResourceControllerStep, UnsettledResourcesScan};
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
use odf::metadata::resources::ResourceExtensionType as _;
use time_source::SystemTimeSource;

use crate::{TaskQueueTransitionError, TaskQueueTransitions, TaskWorkerRegistry};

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
        ResourceControllerStep::run(id, || self.process_step(*id)).await
    }
}

impl TaskController {
    /// Whether the update finished a task, such as a worker recording the
    /// outcome of a task whose deletion waits for it
    fn finishes_task(updated: &ResourceLifecycleMessageStatusUpdated) -> bool {
        use odf::metadata::tasks::TaskStatus as S;

        let key = TypeUri::new_unchecked(S::type_uri_str());
        match updated.changed_conditions.get(&key) {
            Some(ResourceLifecycleMessageConditionChange::Set { value }) => {
                S::from_json(value.clone()).ok() == Some(S::Finished)
            }
            Some(
                ResourceLifecycleMessageConditionChange::SetEmpty
                | ResourceLifecycleMessageConditionChange::Removed,
            )
            | None => false,
        }
    }

    async fn process_step(&self, id: ResourceID) -> Result<ResourceControllerStep, InternalError> {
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
            return Ok(ResourceControllerStep::Done);
        };

        let outcome = if task.needs_cleanup() {
            self.process_deletion(task.as_ref()).await
        } else if task.needs_reconciliation() {
            self.process_reconciliation(id).await
        } else {
            Ok(())
        };
        match outcome {
            Ok(()) => Ok(ResourceControllerStep::Done),
            Err(TaskStepError::Interrupted) => Ok(ResourceControllerStep::Interrupted),
            Err(TaskStepError::Internal(err)) => Err(err),
        }
    }

    /// Cancels a task that has not finished, unless a worker runs it: the
    /// worker records its outcome, and that update brings the task back here
    async fn process_deletion(&self, task: &TaskResourceState) -> Result<(), TaskStepError> {
        use odf::metadata::tasks::TaskStatus as S;

        let conditions = TaskLifecycleConditions::read(&task.status().conditions)?;
        let now = self.time_source.now();
        let id = *task.id();

        match conditions.status {
            S::Running => Ok(()),
            S::Pending => {
                let patch = conditions.cancelled(now, task.headers().deletion_requested_at);
                let expected = task.headers().status_generation;
                transaction!(|lifecycle_service: Arc<
                    dyn ResourceLifecycleService<TaskResource>,
                >|
                 -> Result<_, TaskStepError> {
                    let cancelled = lifecycle_service
                        .update_conditions(&id, expected, &patch)
                        .await?;
                    Self::complete_deletion(lifecycle_service.as_ref(), &cancelled).await
                })
            }
            S::Queued => {
                transaction!(|lifecycle_service: Arc<
                    dyn ResourceLifecycleService<TaskResource>,
                >,
                              transitions: Arc<TaskQueueTransitions>|
                 -> Result<_, TaskStepError> {
                    let cancelled = transitions.cancel_queued(task, now).await?;
                    Self::complete_deletion(lifecycle_service.as_ref(), &cancelled).await
                })
            }
            S::Finished => {
                transaction!(|lifecycle_service: Arc<
                    dyn ResourceLifecycleService<TaskResource>,
                >|
                 -> Result<_, TaskStepError> {
                    Self::complete_deletion(lifecycle_service.as_ref(), task).await
                })
            }
        }
    }

    async fn complete_deletion(
        lifecycle_service: &dyn ResourceLifecycleService<TaskResource>,
        task: &TaskResourceState,
    ) -> Result<(), TaskStepError> {
        let transition = lifecycle_service
            .complete_deletion(&[ResourceDeletionCompletion {
                id: *task.id(),
                expected_status_generation: Some(task.headers().status_generation),
            }])
            .await?;
        for skip in transition.skipped {
            match skip.reason {
                // Completed meanwhile
                ResourceTransitionSkipReason::NotAwaitingCleanup => {}
                ResourceTransitionSkipReason::StatusConflict(_) => {
                    return Err(TaskStepError::Interrupted);
                }
            }
        }
        Ok(())
    }

    /// Admits or rejects a task still `Pending`. For a task past it, such as
    /// after a label edit, only records the generation as reconciled
    async fn process_reconciliation(&self, id: ResourceID) -> Result<(), TaskStepError> {
        use odf::metadata::tasks::TaskStatus as S;

        // 1: Start, committed before admission, the point a restart resumes from
        let started = transaction!(|lifecycle_service: Arc<
            dyn ResourceLifecycleService<TaskResource>,
        >|
         -> Result<_, TaskStepError> {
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
             transitions: Arc<TaskQueueTransitions>|
             -> Result<_, TaskStepError> {
                match decision {
                    AdmissionDecision::AlreadyAdmitted => {
                        lifecycle_service
                            .complete_reconciliation(&id, version)
                            .await?;
                    }
                    AdmissionDecision::Admit(identity) => {
                        let queued = transitions.enqueue(&started, identity, now).await?;
                        lifecycle_service
                            .complete_reconciliation(&id, ResourceVersion::from(queued.headers()))
                            .await?;
                    }
                    AdmissionDecision::Reject(error) => {
                        // Recorded first: a failure is not recorded for a task
                        // being deleted
                        let failed = lifecycle_service
                            .fail_reconciliation(&id, version, &error)
                            .await?;
                        let outcome = odf::metadata::tasks::TaskOutcome::Failed(
                            odf::metadata::tasks::TaskOutcomeFailed {
                                message: error.to_string(),
                                recoverable: false,
                                error: error.to_task_error()?,
                            },
                        );
                        lifecycle_service
                            .update_conditions(
                                &id,
                                failed.headers().status_generation,
                                &conditions.finished(outcome, now, None),
                            )
                            .await?;
                        lifecycle_service.request_deletion(&[id]).await?;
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
        let principal = match provenance.origin {
            // Work of the node runs as the node
            CreationOrigin::Internal { .. } => Principal::Node.handle().int_err()?,
            CreationOrigin::Api { .. } | CreationOrigin::Cli => provenance.principal,
        };
        Ok(AdmissionDecision::Admit(TaskExecutionIdentity {
            principal,
        }))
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

/// How a step of the controller ended short of its work
#[derive(Debug, thiserror::Error)]
enum TaskStepError {
    /// Another writer changed the task during the step
    #[error("Task changed concurrently")]
    Interrupted,

    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl From<TaskQueueTransitionError> for TaskStepError {
    fn from(err: TaskQueueTransitionError) -> Self {
        match err {
            // The controller changes only unclaimed entries
            TaskQueueTransitionError::Interrupted | TaskQueueTransitionError::ClaimLost => {
                Self::Interrupted
            }
            TaskQueueTransitionError::Internal(err) => Self::Internal(err),
        }
    }
}

impl From<ResourceLifecycleTransitionError<TaskResource>> for TaskStepError {
    fn from(err: ResourceLifecycleTransitionError<TaskResource>) -> Self {
        use ResourceLifecycleTransitionError as E;
        match err {
            E::ConcurrentModification(_) => Self::Interrupted,
            err @ (E::LoadFailed(_) | E::Lifecycle(_) | E::Internal(_)) => {
                Self::Internal(err.int_err())
            }
        }
    }
}

impl From<ResourceConditionUpdateError<TaskResource>> for TaskStepError {
    fn from(err: ResourceConditionUpdateError<TaskResource>) -> Self {
        use ResourceConditionUpdateError as E;
        match err {
            E::ConcurrentModification(_) => Self::Interrupted,
            err @ (E::InvalidPatch(_)
            | E::Rejected(_)
            | E::LoadFailed(_)
            | E::Lifecycle(_)
            | E::Internal(_)) => Self::Internal(err.int_err()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
