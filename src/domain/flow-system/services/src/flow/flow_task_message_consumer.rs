// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use database_common::transaction;
use dill::{component, interface, meta};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_flow_system::{Flow, FlowEventStore, MESSAGE_CONSUMER_KAMU_FLOW_TASK, SaveError};
use kamu_resources::{
    MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    ResourceID,
    ResourceLifecycleMessage,
    ResourceLifecycleMessageStatusUpdated,
    ResourceSchemaProvider,
};
use kamu_resources_services::{ConflictRetry, ResourceProcessingError};
use kamu_task_system::{TaskError, TaskOutcome, TaskResource, TaskResult};
use messaging_outbox::{
    InitialConsumerBoundary,
    MessageConsumer,
    MessageConsumerMeta,
    MessageConsumerT,
    MessageConsumptionMode,
};

use crate::FlowTaskProgressService;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Moves a flow on as the `Task` resource it owns runs and finishes.
///
/// Takes everything from the message and never reads the resource, which may
/// be purged before a late message arrives
#[component(pub)]
#[interface(dyn MessageConsumer)]
#[interface(dyn MessageConsumerT<ResourceLifecycleMessage>)]
#[meta(MessageConsumerMeta {
    consumer_name: MESSAGE_CONSUMER_KAMU_FLOW_TASK,
    feeding_producers: &[MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE],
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
        name = "FlowTaskMessageConsumer::consume_message"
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
            self.process_step(
                flow_resource_id,
                updated.resource.id,
                &progress,
                updated.event_time,
            )
        })
        .await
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
        task_resource_id: ResourceID,
        progress: &FlowTaskProgress,
        event_time: DateTime<Utc>,
    ) -> Result<(), ResourceProcessingError> {
        transaction!(|flow_event_store: Arc<dyn FlowEventStore>,
                      flow_task_progress_service: Arc<FlowTaskProgressService>|
         -> Result<_, ResourceProcessingError> {
            let Some(flow_id) = flow_event_store
                .find_flow_by_resource_id(&flow_resource_id)
                .await?
            else {
                tracing::warn!(
                    %flow_resource_id,
                    %task_resource_id,
                    "Ignored the progress of a task resource whose flow does not exist"
                );
                return Ok(());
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
                return Ok(());
            };

            let saved = match progress {
                FlowTaskProgress::Running => {
                    flow_task_progress_service
                        .on_task_running(&mut flow, task_id, event_time)
                        .await
                }
                FlowTaskProgress::Finished(outcome) => {
                    flow_task_progress_service
                        .on_task_finished(&mut flow, task_id, event_time, outcome)
                        .await
                }
            };
            saved.map_err(|err| match err {
                SaveError::ConcurrentModification(_) => ResourceProcessingError::Interrupted,
                SaveError::Internal(err) => err.into(),
            })
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What an update of a `Task` resource means for its flow
#[derive(Debug)]
enum FlowTaskProgress {
    Running,
    Finished(TaskOutcome),
}

impl FlowTaskProgress {
    /// `None` when the update does not move the flow: the flow waits for an
    /// executor until the task runs
    fn from_update(
        updated: &ResourceLifecycleMessageStatusUpdated,
    ) -> Result<Option<Self>, InternalError> {
        use odf::metadata::tasks::TaskStatus as S;

        let Some(status) = updated.changed_condition::<S>().transpose().int_err()? else {
            return Ok(None);
        };
        Ok(match status {
            S::Pending | S::Queued => None,
            S::Running => Some(Self::Running),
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
                Some(Self::Finished(Self::flow_task_outcome(outcome)))
            }
        })
    }

    /// The outcome as flows record it. A `Probe`, the only kind flows can run
    /// as a resource, has no result to pass on
    fn flow_task_outcome(outcome: odf::metadata::tasks::TaskOutcome) -> TaskOutcome {
        use odf::metadata::tasks::TaskOutcome as Outcome;

        match outcome {
            Outcome::Success(_) | Outcome::NoOp(_) => TaskOutcome::Success(TaskResult::empty()),
            Outcome::Failed(failed) => {
                TaskOutcome::Failed(TaskError::general(failed.message, failed.recoverable))
            }
            Outcome::Cancelled(_) => TaskOutcome::Cancelled,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
