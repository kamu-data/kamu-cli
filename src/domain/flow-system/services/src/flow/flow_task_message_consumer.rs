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
use dill::{component, interface, meta};
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_flow_system::{
    Flow,
    FlowController,
    FlowEventStore,
    FlowID,
    FlowProcessLifecycleMessage,
    FlowState,
    MESSAGE_CONSUMER_KAMU_FLOW_TASK,
    MESSAGE_PRODUCER_KAMU_FLOW_PROCESS_STATE_PROJECTOR,
    SaveError,
    get_flow_controller_from_catalog,
};
use kamu_resources::{
    GenericResourceQueryService,
    MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    RequestResourcesDeletionError,
    RequestResourcesDeletionUseCase,
    ResourceID,
    ResourceLifecycleMessage,
    ResourceLifecycleMessageStatusUpdated,
    ResourceSchemaProvider,
    ResourceSnapshot,
};
use kamu_resources_services::{ConflictRetry, ResourceProcessingError};
use kamu_task_system::{TaskError, TaskOutcome, TaskResource};
use messaging_outbox::{
    InitialConsumerBoundary,
    MessageConsumer,
    MessageConsumerMeta,
    MessageConsumerT,
    MessageConsumptionMode,
};

use crate::FlowTaskProgressService;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Moves a flow on as the `Task` resource it owns runs and finishes, and cancels
/// the one of an aborted flow.
///
/// Takes the progress from the message and never reads the resource for it, as
/// it may be purged before a late message arrives
#[component(pub)]
#[interface(dyn MessageConsumer)]
#[interface(dyn MessageConsumerT<ResourceLifecycleMessage>)]
#[interface(dyn MessageConsumerT<FlowProcessLifecycleMessage>)]
#[meta(MessageConsumerMeta {
    consumer_name: MESSAGE_CONSUMER_KAMU_FLOW_TASK,
    feeding_producers: &[
        MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
        MESSAGE_PRODUCER_KAMU_FLOW_PROCESS_STATE_PROJECTOR,
    ],
    consumption_mode: MessageConsumptionMode::TransactionalSelfManaged,
    initial_consumer_boundary: InitialConsumerBoundary::Latest,
})]
pub struct FlowTaskMessageConsumer {
    catalog: dill::Catalog,
}

impl MessageConsumer for FlowTaskMessageConsumer {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl MessageConsumerT<ResourceLifecycleMessage> for FlowTaskMessageConsumer {
    #[tracing::instrument(
        level = "debug",
        skip_all,
        name = "FlowTaskMessageConsumer[ResourceLifecycleMessage]"
    )]
    async fn consume_message(
        &self,
        _target_catalog: &dill::Catalog,
        message: &ResourceLifecycleMessage,
    ) -> Result<(), InternalError> {
        let ResourceLifecycleMessage::StatusUpdated(updated) = message else {
            return Ok(());
        };
        if updated.resource.schema != *TaskResource::type_uri() {
            return Ok(());
        }
        let Some(flow_resource_id) = Self::owning_flow(updated) else {
            return Ok(());
        };
        let Some(progress) = FlowTaskProgress::from_update(updated)? else {
            return Ok(());
        };

        tracing::debug!(
            task_resource_id = %updated.resource.id,
            %flow_resource_id,
            ?progress,
            "Received progress of a flow's task resource"
        );

        ConflictRetry::run(&flow_resource_id, || {
            self.process_step(flow_resource_id, updated, &progress)
        })
        .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl MessageConsumerT<FlowProcessLifecycleMessage> for FlowTaskMessageConsumer {
    #[tracing::instrument(
        level = "debug",
        skip_all,
        name = "FlowTaskMessageConsumer[FlowProcessLifecycleMessage]"
    )]
    async fn consume_message(
        &self,
        _target_catalog: &dill::Catalog,
        message: &FlowProcessLifecycleMessage,
    ) -> Result<(), InternalError> {
        let FlowProcessLifecycleMessage::FlowAborted(aborted) = message else {
            return Ok(());
        };
        let Some(task_resource_id) = self.find_last_task_resource(aborted.flow_id).await? else {
            return Ok(());
        };

        tracing::debug!(
            flow_id = %aborted.flow_id,
            %task_resource_id,
            "Cancelling the task resource of an aborted flow"
        );
        ConflictRetry::run(&task_resource_id, || self.cancel_task(task_resource_id)).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl FlowTaskMessageConsumer {
    fn owning_flow(updated: &ResourceLifecycleMessageStatusUpdated) -> Option<ResourceID> {
        updated
            .resource
            .headers
            .owner_references
            .iter()
            .flatten()
            .find(|owner| owner.r#type == *odf::metadata::flows::FlowRun::type_uri())
            .map(|owner| owner.id)
    }

    async fn process_step(
        &self,
        flow_resource_id: ResourceID,
        updated: &ResourceLifecycleMessageStatusUpdated,
        progress: &FlowTaskProgress,
    ) -> Result<(), ResourceProcessingError> {
        let task_resource_id = updated.resource.id;
        let event_time = updated.event_time;

        let flow_exists =
            transaction!(|transaction_catalog,
                          flow_event_store: Arc<dyn FlowEventStore>,
                          flow_task_progress_service: Arc<FlowTaskProgressService>|
             -> Result<_, ResourceProcessingError> {
                let Some(flow_id) = flow_event_store
                    .find_flow_by_resource_id(&flow_resource_id)
                    .await?
                else {
                    return Ok(false);
                };
                let mut flow = Flow::load(flow_id, flow_event_store.as_ref())
                    .await
                    .int_err()?;

                let last_task_id = flow.task_ids.last().copied();
                let Some(task_id) =
                    last_task_id.filter(|_| flow.last_task_resource_id == Some(task_resource_id))
                else {
                    tracing::info!(
                        %flow_id,
                        %task_resource_id,
                        "Flow ignores a task resource that is not its latest task"
                    );
                    return Ok(true);
                };

                let saved = match progress {
                    FlowTaskProgress::Waiting => Ok(()),
                    FlowTaskProgress::Running => {
                        flow_task_progress_service
                            .on_task_running(&mut flow, task_id, event_time)
                            .await
                    }
                    FlowTaskProgress::Finished(outcome) => {
                        let controller = get_flow_controller_from_catalog(
                            &transaction_catalog,
                            &flow.flow_binding.flow_type,
                        )?;
                        let outcome = Self::map_task_outcome(&*controller, &flow, outcome).await;
                        flow_task_progress_service
                            .on_task_finished(&mut flow, task_id, event_time, &outcome)
                            .await
                    }
                };
                match saved {
                    Ok(()) => Ok(true),
                    Err(SaveError::ConcurrentModification(_)) => {
                        Err(ResourceProcessingError::Interrupted)
                    }
                    Err(SaveError::Internal(err)) => Err(err.into()),
                }
            })?;
        if flow_exists {
            return Ok(());
        }

        tracing::warn!(
            %flow_resource_id,
            %task_resource_id,
            ?progress,
            "Flow of a task resource does not exist; the task is cancelled unless finished"
        );
        match progress {
            FlowTaskProgress::Waiting | FlowTaskProgress::Running => {
                self.cancel_task(task_resource_id).await
            }
            FlowTaskProgress::Finished(_) => Ok(()),
        }
    }

    /// The outcome of the task as the flow records it. An outcome the controller
    /// cannot convert, such as a result that does not decode, fails this flow
    /// for good, rather than stopping the consumer for every flow
    async fn map_task_outcome(
        flow_controller: &dyn FlowController,
        flow: &FlowState,
        outcome: &odf::metadata::tasks::TaskOutcome,
    ) -> TaskOutcome {
        flow_controller
            .map_task_outcome(flow, outcome.clone())
            .await
            .unwrap_or_else(|err| {
                tracing::error!(
                    flow_id = %flow.flow_id,
                    error = ?err,
                    error_msg = %err,
                    "Flow fails, as the outcome of its task could not be converted"
                );
                TaskOutcome::Failed(TaskError::general(
                    "The outcome of the task could not be read",
                    false,
                ))
            })
    }

    /// The latest task of the flow, the only one that may be unfinished, if it is
    /// a `Task` resource
    async fn find_last_task_resource(
        &self,
        flow_id: FlowID,
    ) -> Result<Option<ResourceID>, InternalError> {
        transaction!(
            |flow_event_store: Arc<dyn FlowEventStore>| -> Result<_, InternalError> {
                let maybe_flow = Flow::try_load(flow_id, flow_event_store.as_ref())
                    .await
                    .int_err()?;
                Ok(maybe_flow.and_then(|flow| flow.last_task_resource_id))
            }
        )
    }

    /// Requests deletion of the task, which cancels it. A task that has
    /// finished, is being deleted already or was purged is left alone
    async fn cancel_task(
        &self,
        task_resource_id: ResourceID,
    ) -> Result<(), ResourceProcessingError> {
        transaction!(
            |generic_resource_query_service: Arc<dyn GenericResourceQueryService>,
             request_deletion_use_case: Arc<dyn RequestResourcesDeletionUseCase<TaskResource>>|
             -> Result<_, ResourceProcessingError> {
                let Some(task) = generic_resource_query_service
                    .get_snapshot_by_id(&task_resource_id)
                    .await?
                else {
                    return Ok(());
                };
                if Self::is_finished_or_being_deleted(&task)? {
                    tracing::debug!(
                        %task_resource_id,
                        "Task resource needs no cancellation: finished or being deleted"
                    );
                    return Ok(());
                }
                request_deletion_use_case
                    .execute(task.headers.account.did, vec![task_resource_id])
                    .await
                    .map_err(Self::deletion_error)
            }
        )
    }

    /// Whether the task needs no cancellation: it has finished, or its deletion
    /// was requested already
    fn is_finished_or_being_deleted(task: &ResourceSnapshot) -> Result<bool, InternalError> {
        use odf::metadata::tasks::TaskStatus as S;

        if task.headers.deletion_requested_at.is_some() {
            return Ok(true);
        }
        let status = task
            .status
            .as_ref()
            .and_then(|status| status.conditions.get::<S>())
            .transpose()
            .int_err()?;
        Ok(match status {
            Some(S::Finished) => true,
            Some(S::Pending | S::Queued | S::Running) | None => false,
        })
    }

    fn deletion_error(err: RequestResourcesDeletionError) -> ResourceProcessingError {
        use RequestResourcesDeletionError as E;

        match err {
            E::ConcurrentModification(_) => ResourceProcessingError::Interrupted,
            E::Access(_) | E::Internal(_) => err.int_err().into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What an update of a `Task` resource means for its flow
#[derive(Debug)]
enum FlowTaskProgress {
    /// Not run yet, or queued again after its worker stopped
    Waiting,
    Running,
    Finished(odf::metadata::tasks::TaskOutcome),
}

impl FlowTaskProgress {
    /// `None` when the update does not set the status of the task
    fn from_update(
        updated: &ResourceLifecycleMessageStatusUpdated,
    ) -> Result<Option<Self>, InternalError> {
        use odf::metadata::tasks::TaskStatus as S;

        let Some(status) = updated.changed_condition::<S>().transpose().int_err()? else {
            return Ok(None);
        };
        Ok(Some(match status {
            S::Pending | S::Queued => Self::Waiting,
            S::Running => Self::Running,
            S::Finished => {
                let outcome = updated
                    .changed_condition()
                    .transpose()
                    .int_err()?
                    .ok_or_else(|| {
                        InternalError::new(format!(
                            "Task resource {} finished without an outcome",
                            updated.resource.id
                        ))
                    })?;
                Self::Finished(outcome)
            }
        }))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
