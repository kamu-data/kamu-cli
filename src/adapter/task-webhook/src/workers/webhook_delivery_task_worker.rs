// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use background_agent_host::CancellationToken;
use chrono::TimeDelta;
use database_common::transaction;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_adapter_task_dataset::ExecutionDenied;
use kamu_datasets::{DatasetPermission, DatasetPermissionChecker, DatasetPermissionError};
use kamu_resources::{CreationProvenance, DeclarativeResourceState, ResourceConditionsPatch};
use kamu_task_system::{
    TaskErrorPayload,
    TaskPayload,
    TaskResourceSpec,
    WebhookDeliveryProgress,
    WebhookRetrySchedule,
};
use kamu_task_system_services::{
    OnCancellation,
    TaskContinuation,
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskQueueError,
    TaskQueueService,
    TaskSpanOutcome,
    TaskWorker,
};
use kamu_webhooks::{
    PreparedWebhookRequest,
    WebhookDeliveryAttempt,
    WebhookDeliveryID,
    WebhookDeliveryService,
    WebhookEventType,
    WebhookResponse,
    WebhookSendError,
    WebhookSender,
    WebhookSubscriptionID,
    WebhookSubscriptionQueryMode,
    WebhookSubscriptionQueryService,
    WebhookSubscriptionStatus,
    WebhookWatermark,
};
use time_source::SystemTimeSource;
use uuid::Uuid;

use crate::{WebhookDeliveryFailed, WebhookDeliveryFailureReason, WebhookDeliveryResultPayload};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Sends one event to the receiver of a webhook subscription, at least once and
/// with the same delivery ID each time. A shutdown or a crash while sending
/// leaves it unknown whether the receiver got the event, so it is sent again.
///
/// The services of the webhooks domain come from the catalog of the execution:
/// every process registers the worker, but only the API server has them
#[dill::component(pub)]
pub struct WebhookDeliveryTaskWorker {
    time_source: Arc<dyn SystemTimeSource>,
}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl TaskWorker for WebhookDeliveryTaskWorker {
    const KIND: &'static str = "WebhookDelivery";
    const AGENT_NAME: &'static str =
        "dev.kamu.adapter.task-webhook.TaskWorkerAgent.WebhookDelivery";

    #[tracing::instrument(level = "info", name = WebhookDeliveryTaskWorker_execute, skip_all, fields(subscription, outcome))]
    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        self.deliver(execution, shutdown)
            .await
            .inspect_err(|_| TaskSpanOutcome::Failed.record())
    }
}

impl WebhookDeliveryTaskWorker {
    /// Records the span outcome of every end it returns; the caller records a
    /// failure
    async fn deliver(
        &self,
        execution: &TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        let delivery = ClaimedDelivery::of(execution)?;
        tracing::Span::current().record(
            "subscription",
            tracing::field::display(delivery.subscription_id),
        );
        let webhook_sender = execution
            .catalog()
            .get_one::<dyn WebhookSender>()
            .int_err()?;

        let mut maybe_progress = execution
            .state()
            .status()
            .conditions
            .get::<WebhookDeliveryProgress>()
            .transpose()
            .int_err()?;

        loop {
            let (mut progress, request) =
                match Self::prepare(execution, &delivery, maybe_progress.as_ref()).await? {
                    Preparation::Prepared(progress, request) => (progress, request),
                    Preparation::NotWanted => {
                        tracing::info!("Nothing sent: the subscription does not take the event");
                        let outcome = odf::metadata::tasks::TaskOutcome::NoOp(
                            odf::metadata::tasks::TaskOutcomeNoOp {},
                        );
                        execution.finish(outcome, OnCancellation::Cancel).await?;
                        TaskSpanOutcome::NoOp.record();
                        return Ok(TaskExecutionEnd::Finished);
                    }
                    Preparation::Denied(dataset_id) => {
                        tracing::warn!(
                            %dataset_id,
                            "Nothing sent: the identity of the task does not maintain the dataset"
                        );
                        let outcome = Self::denied_outcome(dataset_id)?;
                        execution.finish(outcome, OnCancellation::Cancel).await?;
                        TaskSpanOutcome::Failed.record();
                        return Ok(TaskExecutionEnd::Finished);
                    }
                    Preparation::Cancelled => {
                        execution.cancel().await?;
                        TaskSpanOutcome::Cancelled.record();
                        return Ok(TaskExecutionEnd::Finished);
                    }
                };

            // A cancellation does not interrupt the sending, which the sender
            // limits in time: the task would not know whether the receiver got
            // the event
            let sent = tokio::select! {
                biased;

                () = shutdown.cancelled() => {
                    TaskSpanOutcome::ShutDown.record();
                    return Ok(TaskExecutionEnd::ShutDown);
                }
                sent = webhook_sender.send_webhook(
                    request.target_url,
                    request.payload_bytes,
                    request.headers,
                ) => sent,
            };

            let attempt = delivery.attempt(&progress);
            let sent = SentAttempt::try_from(sent)?;
            let record = match &sent.result {
                Ok(response_status) => AttemptRecord::Last(
                    TaskPayload::to_success(&WebhookDeliveryResultPayload {
                        attempts: attempt.number,
                        response_status: *response_status,
                    })
                    .int_err()?,
                ),
                Err(failure) => {
                    progress.failed_attempts += 1;
                    match delivery.retries.delay_after(progress.failed_attempts) {
                        Some(delay) => AttemptRecord::Retried { progress, delay },
                        None => AttemptRecord::Last(Self::failed_outcome(failure)?),
                    }
                }
            };
            Self::record(execution, &delivery, &attempt, sent.maybe_response, &record).await?;

            let delay = match record {
                AttemptRecord::Last(outcome) => {
                    TaskSpanOutcome::from(&outcome).record();
                    return Ok(TaskExecutionEnd::Finished);
                }
                AttemptRecord::Retried { progress, delay } => {
                    maybe_progress = Some(progress);
                    delay
                }
            };
            tracing::info!(attempt = attempt.number, %delay, "Waiting to send again");
            tokio::select! {
                biased;

                () = shutdown.cancelled() => {
                    TaskSpanOutcome::ShutDown.record();
                    return Ok(TaskExecutionEnd::ShutDown);
                }
                () = execution.cancellation_requested() => {
                    execution.cancel().await?;
                    TaskSpanOutcome::Cancelled.record();
                    return Ok(TaskExecutionEnd::Finished);
                }
                () = self.time_source.sleep(delay) => {}
            }
        }
    }

    /// Counts the next attempt and signs its request, if the identity of the
    /// task may still send it and the subscription still takes the event. The
    /// task is written first: an execution that lost its claim records no
    /// attempt
    async fn prepare(
        execution: &TaskExecution,
        delivery: &ClaimedDelivery,
        maybe_progress: Option<&WebhookDeliveryProgress>,
    ) -> Result<Preparation, TaskExecutionError> {
        execution
            .redo_interrupted(|| async {
                let prepared = transaction!(
                    #[catalog(execution.catalog())]
                    |task_queue_service: Arc<TaskQueueService>,
                     principal: Arc<Principal>,
                     dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
                     webhook_subscription_query_service: Arc<
                        dyn WebhookSubscriptionQueryService,
                    >,
                     webhook_delivery_service: Arc<dyn WebhookDeliveryService>|
                     -> Result<_, PrepareError> {
                        if let Some(dataset_id) = delivery
                            .denied_dataset(&principal, dataset_permission_checker.as_ref())
                            .await?
                        {
                            return Ok(Preparation::Denied(dataset_id));
                        }
                        if !delivery
                            .is_wanted(webhook_subscription_query_service.as_ref())
                            .await?
                        {
                            return Ok(Preparation::NotWanted);
                        }

                        let progress = WebhookDeliveryProgress {
                            attempt: maybe_progress.map_or(0, |progress| progress.attempt) + 1,
                            attempt_id: Uuid::new_v4(),
                            failed_attempts: maybe_progress
                                .map_or(0, |progress| progress.failed_attempts),
                        };
                        let patch = ResourceConditionsPatch::new().set(progress.clone());
                        match execution
                            .save_conditions_in(&task_queue_service, &patch)
                            .await?
                        {
                            TaskContinuation::Continue => {}
                            TaskContinuation::CancellationRequested => {
                                return Err(PrepareError::Cancelled);
                            }
                        }

                        let request = webhook_delivery_service
                            .prepare_attempt(
                                &delivery.attempt(&progress),
                                delivery.subscription_id,
                                &delivery.event_type,
                                delivery.payload.clone(),
                            )
                            .await?;
                        Ok(Preparation::Prepared(progress, request))
                    }
                );
                match prepared {
                    Ok(preparation) => Ok(preparation),
                    Err(PrepareError::Cancelled) => Ok(Preparation::Cancelled),
                    Err(PrepareError::Task(err)) => Err(err),
                }
            })
            .await
    }

    /// Records how an attempt ended, whether cancellation was requested or not:
    /// the event cannot be taken back. The task is written first, as in
    /// [`Self::prepare`]
    async fn record(
        execution: &TaskExecution,
        delivery: &ClaimedDelivery,
        attempt: &WebhookDeliveryAttempt,
        maybe_response: Option<WebhookResponse>,
        record: &AttemptRecord,
    ) -> Result<(), TaskExecutionError> {
        execution
            .redo_interrupted(|| async {
                transaction!(
                    #[catalog(execution.catalog())]
                    |task_queue_service: Arc<TaskQueueService>,
                     webhook_delivery_service: Arc<dyn WebhookDeliveryService>|
                     -> Result<_, TaskQueueError> {
                        // A cancellation ends the task before its next attempt
                        let _: TaskContinuation = match record {
                            AttemptRecord::Last(outcome) => {
                                execution
                                    .finish_in(
                                        &task_queue_service,
                                        outcome.clone(),
                                        OnCancellation::Finish,
                                    )
                                    .await?
                            }
                            AttemptRecord::Retried { progress, .. } => {
                                let patch = ResourceConditionsPatch::new().set(progress.clone());
                                execution
                                    .save_conditions_in(&task_queue_service, &patch)
                                    .await?
                            }
                        };

                        if let Some(response) = maybe_response.clone() {
                            webhook_delivery_service
                                .record_response(
                                    attempt,
                                    delivery.subscription_id,
                                    &delivery.event_type,
                                    response,
                                    delivery.maybe_watermark.clone(),
                                )
                                .await?;
                        }
                        Ok(())
                    }
                )
            })
            .await
    }

    /// The same outcome as of a task of a dataset job that may not use its
    /// dataset
    fn denied_outcome(
        dataset_id: odf::DatasetID,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        Ok(odf::metadata::tasks::TaskOutcome::Failed(
            odf::metadata::tasks::TaskOutcomeFailed {
                message: "A dataset that the task needs does not exist, or the task may not use it"
                    .to_string(),
                recoverable: false,
                error: Some(ExecutionDenied::new(dataset_id).to_task_error().int_err()?),
            },
        ))
    }

    fn failed_outcome(
        failure: &WebhookDeliveryFailed,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        let message = match (failure.reason, failure.response_status) {
            (WebhookDeliveryFailureReason::FailedToConnect, _) => {
                "Could not connect to the receiver".to_string()
            }
            (WebhookDeliveryFailureReason::ConnectionTimeout, _) => {
                "The receiver did not answer in time".to_string()
            }
            (WebhookDeliveryFailureReason::UnsuccessfulResponse, None) => {
                "The receiver rejected the event".to_string()
            }
            (WebhookDeliveryFailureReason::UnsuccessfulResponse, Some(status)) => {
                format!("The receiver answered with status {status}")
            }
        };
        Ok(odf::metadata::tasks::TaskOutcome::Failed(
            odf::metadata::tasks::TaskOutcomeFailed {
                message,
                recoverable: true,
                error: Some(failure.to_task_error().int_err()?),
            },
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the spec of a claimed task asks to deliver
struct ClaimedDelivery {
    id: WebhookDeliveryID,
    dataset_id: Option<odf::DatasetID>,
    subscription_id: WebhookSubscriptionID,
    event_type: WebhookEventType,
    payload: serde_json::Value,
    maybe_watermark: Option<WebhookWatermark>,
    retries: WebhookRetrySchedule,
    is_by_node: bool,
}

impl ClaimedDelivery {
    fn of(execution: &TaskExecution) -> Result<Self, InternalError> {
        let TaskResourceSpec::WebhookDelivery(spec) = execution.state().spec() else {
            return Err(InternalError::new("The task is not a webhook delivery"));
        };
        // Automatic deliveries go on from the cursor, so nobody else moves it
        let is_by_node =
            CreationProvenance::from_conditions(&execution.state().status().conditions)?
                .is_some_and(|provenance| provenance.is_internal());
        let params = &spec.params;
        Ok(Self {
            id: WebhookDeliveryID::new(*execution.id().as_ref()),
            dataset_id: params.target.as_ref().map(|target| target.did.clone()),
            subscription_id: WebhookSubscriptionID::new(params.subscription),
            event_type: WebhookEventType::try_new(&params.event_type).int_err()?,
            payload: serde_json::Value::Object(params.payload.clone()),
            maybe_watermark: if is_by_node {
                params.watermark.clone().map(Into::into)
            } else {
                None
            },
            retries: WebhookRetrySchedule::new(params.retry_policy.as_ref()),
            is_by_node,
        })
    }

    fn attempt(&self, progress: &WebhookDeliveryProgress) -> WebhookDeliveryAttempt {
        WebhookDeliveryAttempt {
            delivery_id: self.id,
            number: progress.attempt,
            record_id: WebhookDeliveryID::new(progress.attempt_id),
        }
    }

    /// The target dataset, when the identity of a task that the node did not
    /// create no longer maintains it. The payload is that identity's own, and
    /// the node signs it with the subscription's secret. Only administrators
    /// apply a task without a target
    async fn denied_dataset(
        &self,
        principal: &Principal,
        dataset_permission_checker: &dyn DatasetPermissionChecker,
    ) -> Result<Option<odf::DatasetID>, InternalError> {
        if self.is_by_node {
            return Ok(None);
        }
        let Some(dataset_id) = &self.dataset_id else {
            return Ok(None);
        };
        match dataset_permission_checker
            .check_permission(principal, dataset_id, DatasetPermission::Maintain)
            .await
        {
            Ok(()) => Ok(None),
            Err(DatasetPermissionError::NotFound(_) | DatasetPermissionError::Access(_)) => {
                Ok(Some(dataset_id.clone()))
            }
            Err(DatasetPermissionError::Internal(err)) => Err(err),
        }
    }

    /// Whether the subscription still exists, is enabled and takes the event
    /// type. It must be one of the target dataset: applying the task took
    /// `Maintain` on that dataset only, and the payload is signed with the
    /// subscription's secret
    async fn is_wanted(
        &self,
        webhook_subscription_query_service: &dyn WebhookSubscriptionQueryService,
    ) -> Result<bool, InternalError> {
        let maybe_subscription = webhook_subscription_query_service
            .find_webhook_subscription(self.subscription_id, WebhookSubscriptionQueryMode::Active)
            .await?;
        Ok(maybe_subscription.is_some_and(|subscription| {
            subscription.dataset_id() == self.dataset_id.as_ref()
                && subscription.status() == WebhookSubscriptionStatus::Enabled
                && subscription.event_types().contains(&self.event_type)
        }))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

enum Preparation {
    Prepared(WebhookDeliveryProgress, PreparedWebhookRequest),
    NotWanted,
    /// The identity of the task may no longer send to the dataset's subscription
    Denied(odf::DatasetID),
    Cancelled,
}

/// Rolls the preparation back
#[derive(Debug, thiserror::Error)]
enum PrepareError {
    #[error("Cancellation of the task was requested")]
    Cancelled,

    #[error(transparent)]
    Task(#[from] TaskQueueError),
}

impl From<InternalError> for PrepareError {
    fn from(err: InternalError) -> Self {
        Self::Task(err.into())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How the sending of an attempt ended
struct SentAttempt {
    maybe_response: Option<WebhookResponse>,
    /// The status of a successful response
    result: Result<u16, WebhookDeliveryFailed>,
}

impl TryFrom<Result<WebhookResponse, WebhookSendError>> for SentAttempt {
    type Error = InternalError;

    fn try_from(sent: Result<WebhookResponse, WebhookSendError>) -> Result<Self, Self::Error> {
        use WebhookDeliveryFailureReason as Reason;

        let no_response = |reason| Self {
            maybe_response: None,
            result: Err(WebhookDeliveryFailed {
                reason,
                response_status: None,
            }),
        };
        Ok(match sent {
            Ok(response) => {
                let status = response.status_code.as_u16();
                let result = if response.status_code.is_success() {
                    Ok(status)
                } else {
                    tracing::error!(status, "The receiver rejected the webhook");
                    Err(WebhookDeliveryFailed {
                        reason: Reason::UnsuccessfulResponse,
                        response_status: Some(status),
                    })
                };
                Self {
                    maybe_response: Some(response),
                    result,
                }
            }
            // The sender has logged the error
            Err(WebhookSendError::FailedToConnect(_)) => no_response(Reason::FailedToConnect),
            Err(WebhookSendError::ConnectionTimeout(_)) => no_response(Reason::ConnectionTimeout),
            Err(WebhookSendError::Internal(err)) => return Err(err),
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the record of an attempt does to the task
enum AttemptRecord {
    /// Finishes it
    Last(odf::metadata::tasks::TaskOutcome),
    /// Saves the progress, to send again after the delay
    Retried {
        progress: WebhookDeliveryProgress,
        delay: TimeDelta,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
