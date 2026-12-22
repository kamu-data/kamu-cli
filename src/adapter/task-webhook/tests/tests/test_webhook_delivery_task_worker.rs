// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use background_agent_host::CancellationToken;
use chrono::{TimeDelta, Utc};
use database_common::PaginationOpts;
use database_common::testing::in_committed_transaction;
use dill::CatalogBuilder;
use internal_error::InternalError;
use kamu_adapter_task_dataset::ExecutionDenied;
use kamu_adapter_task_webhook::{
    WebhookDeliveryFailed,
    WebhookDeliveryFailureReason,
    WebhookDeliveryResultPayload,
    WebhookDeliveryTaskWorker,
    register_worker_dependencies,
};
use kamu_datasets::DatasetPermission;
use kamu_resources::{DeclarativeResourceState, ResourceID};
use kamu_task_system::{ClaimToken, KamuTaskKind, TaskQueueRepository, WebhookDeliveryProgress};
use kamu_task_system_services::testing::{
    BaseTaskServiceHarness,
    BaseTaskServiceHarnessOpts,
    ScriptedTaskQueueRepository,
    TaskQueueScript,
};
use kamu_task_system_services::{TaskExecution, TaskExecutionError, TaskWorker};
use kamu_webhooks::*;
use kamu_webhooks_inmem::{
    InMemoryWebhookDeliveryRepository,
    InMemoryWebhookSubscriptionEventStore,
    InMemoryWebhookWatermarkRepository,
};
use kamu_webhooks_services::{
    HEADER_WEBHOOK_DELIVERY_ATTEMPT,
    HEADER_WEBHOOK_DELIVERY_ID,
    WebhookDeliveryServiceImpl,
    WebhookSecretGeneratorImpl,
    WebhookSignerImpl,
    WebhookSubscriptionQueryServiceImpl,
};
use pretty_assertions::assert_eq;
use serde_json::json;
use tokio::sync::{Notify, watch};
use url::Url;
use uuid::Uuid;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_delivery_accepted_by_the_receiver() {
    let (harness, id) = WebhookDeliveryHarness::with_delivery([Answer::Status(202)]).await;

    harness.run(&id).await;

    harness.assert_accepted(&id, 1, 202).await;
    assert_eq!(harness.sent(), [SentWebhook::new(&id, 1)]);
    assert_eq!(harness.recorded_status(&id).await, Some(202));
    assert_eq!(
        harness.watermark().await,
        Some(json!({"position": 1}).into())
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_delivery_the_receiver_does_not_accept() {
    let cases = [
        (
            Answer::Status(500),
            "The receiver answered with status 500",
            WebhookDeliveryFailureReason::UnsuccessfulResponse,
            Some(500),
        ),
        (
            Answer::Fails(
                WebhookSendFailedToConnectError {
                    target_url: WebhookDeliveryHarness::target_url(),
                }
                .into(),
            ),
            "Could not connect to the receiver",
            WebhookDeliveryFailureReason::FailedToConnect,
            None,
        ),
        (
            Answer::Fails(
                WebhookSendConnectionTimeoutError {
                    target_url: WebhookDeliveryHarness::target_url(),
                    timeout: Duration::from_secs(10),
                }
                .into(),
            ),
            "The receiver did not answer in time",
            WebhookDeliveryFailureReason::ConnectionTimeout,
            None,
        ),
    ];

    for (answer, message, reason, response_status) in cases {
        let (harness, id) = WebhookDeliveryHarness::with_delivery([answer]).await;

        harness.run(&id).await;

        let failed = harness.failure(&id).await;
        assert_eq!(failed.message, message);
        assert!(failed.recoverable);
        assert_eq!(
            harness.failure_payload::<WebhookDeliveryFailed>(&id).await,
            WebhookDeliveryFailed {
                reason,
                response_status,
            }
        );
        assert_eq!(harness.recorded_status(&id).await, response_status);
        assert_eq!(harness.watermark().await, None);

        // The URL of the receiver may contain a token
        let task = format!("{:?}", harness.task(&id).await);
        assert!(!task.contains("secret"), "{task}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_an_unexpected_send_error_is_left_to_the_agent() {
    let error = InternalError::new("broken").into();
    let (harness, id) = WebhookDeliveryHarness::with_delivery([Answer::Fails(error)]).await;

    harness
        .assert_left_to_agent(harness.worker().as_ref(), &id)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_nothing_is_sent_when_the_subscription_does_not_take_the_event() {
    let cases: [(&str, SubscriptionChange); 4] = [
        ("paused", |subscription| subscription.pause().unwrap()),
        ("unreachable", |subscription| {
            subscription.mark_unreachable().unwrap();
        }),
        ("removed", |subscription| subscription.remove().unwrap()),
        ("other event types", |subscription| {
            subscription
                .modify(
                    WebhookDeliveryHarness::target_url(),
                    subscription.label().clone(),
                    vec![WebhookEventTypeCatalog::test()],
                )
                .unwrap();
        }),
    ];

    for (case, change) in cases {
        let (harness, id) = WebhookDeliveryHarness::with_delivery([]).await;
        harness.change_subscription(change).await;

        harness.run(&id).await;

        assert_matches!(
            harness.outcome(&id).await,
            odf::metadata::tasks::TaskOutcome::NoOp(_),
            "{case}"
        );
        assert_eq!(harness.sent(), [], "{case}");
        assert_eq!(harness.watermark().await, None, "{case}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Automatic deliveries go on from the watermark
#[test_log::test(tokio::test)]
async fn test_a_delivery_applied_directly_leaves_the_watermark() {
    let harness = WebhookDeliveryHarness::new([Answer::Status(202)]).await;
    let id = harness
        .queue_as(WebhookDeliveryHarness::OWNER, json!({}))
        .await;

    harness.run(&id).await;

    harness.assert_accepted(&id, 1, 202).await;
    assert_eq!(harness.watermark().await, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The node signs the payload of a delivery that a user applied, so it is sent
/// only while that user maintains the dataset
#[test_log::test(tokio::test)]
async fn test_a_delivery_applied_by_whom_no_longer_maintains_the_dataset_is_denied() {
    let harness = WebhookDeliveryHarness::new([Answer::Status(202)]).await;
    let dataset_id = harness.dataset.did.clone();
    harness.grant("maintainer", &harness.dataset, DatasetPermission::Maintain);
    let by_user = harness.queue_as("maintainer", json!({})).await;
    let by_node = harness.queue(json!({})).await;
    for account in ["maintainer", WebhookDeliveryHarness::OWNER] {
        harness.revoke(account, &dataset_id);
    }

    harness.run(&by_user).await;
    harness.run(&by_node).await;

    assert!(!harness.failure(&by_user).await.recoverable);
    assert_eq!(
        harness.failure_payload::<ExecutionDenied>(&by_user).await,
        ExecutionDenied::new(dataset_id)
    );
    harness.assert_accepted(&by_node, 1, 202).await;
    assert_eq!(harness.sent(), [SentWebhook::new(&by_node, 1)]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_delivery_applied_by_a_maintainer_is_delivered() {
    let harness = WebhookDeliveryHarness::new([Answer::Status(202)]).await;
    harness.grant("maintainer", &harness.dataset, DatasetPermission::Maintain);
    let id = harness.queue_as("maintainer", json!({})).await;
    harness.revoke(WebhookDeliveryHarness::OWNER, &harness.dataset.did);

    harness.run(&id).await;

    harness.assert_accepted(&id, 1, 202).await;
    assert_eq!(harness.sent(), [SentWebhook::new(&id, 1)]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_retry_is_denied_once_its_applier_no_longer_maintains_the_dataset() {
    let harness = WebhookDeliveryHarness::new([Answer::Status(500)]).await;
    let dataset_id = harness.dataset.did.clone();
    harness.grant("maintainer", &harness.dataset, DatasetPermission::Maintain);
    let id = harness
        .queue_as("maintainer", json!({"maxAttempts": 2, "minDelay": "10s"}))
        .await;
    harness.revoke(WebhookDeliveryHarness::OWNER, &dataset_id);

    harness
        .run_changing_before_retry(&id, || harness.revoke("maintainer", &dataset_id))
        .await;

    assert!(!harness.failure(&id).await.recoverable);
    assert_eq!(
        harness.failure_payload::<ExecutionDenied>(&id).await,
        ExecutionDenied::new(dataset_id)
    );
    assert_eq!(harness.sent(), [SentWebhook::new(&id, 1)]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Whoever maintains one dataset sends nothing to the subscriptions of another
#[test_log::test(tokio::test)]
async fn test_nothing_is_sent_to_a_subscription_of_another_dataset() {
    let harness = WebhookDeliveryHarness::new([]).await;
    let bar = harness
        .add_dataset(WebhookDeliveryHarness::OWNER, "bar")
        .await;
    let id = harness.queue_for(&bar, json!({})).await;

    harness.run(&id).await;

    assert_matches!(
        harness.outcome(&id).await,
        odf::metadata::tasks::TaskOutcome::NoOp(_)
    );
    assert_eq!(harness.sent().len(), 0);
    assert_eq!(harness.recorded_attempts().await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_failed_attempt_is_retried_by_the_policy_of_the_task() {
    let harness = WebhookDeliveryHarness::new([
        Answer::Status(500),
        Answer::Status(503),
        Answer::Status(200),
    ])
    .await;
    let id = harness
        .queue(json!({"maxAttempts": 3, "minDelay": "10s"}))
        .await;

    harness.run_on_a_running_clock(&id).await;

    harness.assert_accepted(&id, 3, 200).await;
    // The receiver sees one delivery
    assert_eq!(
        harness.sent(),
        [1, 2, 3].map(|attempt| SentWebhook::new(&id, attempt))
    );
    assert_eq!(harness.progress(&id).await.failed_attempts, 2);
    assert_eq!(harness.recorded_attempts().await, 3);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_the_last_failed_attempt_ends_the_task() {
    let harness = WebhookDeliveryHarness::new([Answer::Status(500), Answer::Status(503)]).await;
    let id = harness
        .queue(json!({"maxAttempts": 2, "minDelay": "10s"}))
        .await;

    harness.run_on_a_running_clock(&id).await;

    assert_eq!(
        harness.failure(&id).await.message,
        "The receiver answered with status 503"
    );
    assert_eq!(harness.sent().len(), 2);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_an_attempt_cut_off_while_sending_is_sent_again() {
    let (harness, id) =
        WebhookDeliveryHarness::with_delivery([Answer::WhenReleased(200), Answer::Status(200)])
            .await;
    let mut execution = harness.claim_task(&id).await;

    harness
        .run_until(
            harness.worker().as_ref(),
            &mut execution,
            harness.wait_sent(1),
        )
        .await;
    BaseTaskServiceHarness::abandon_claim(&execution).await;
    harness.run(&id).await;

    // It is no failure, which would have ended the task
    harness.assert_accepted(&id, 2, 200).await;
    assert_eq!(
        harness.sent(),
        [1, 2].map(|attempt| SentWebhook::new(&id, attempt))
    );
    assert_eq!(harness.progress(&id).await.failed_attempts, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_shutdown_stops_the_sending_and_the_wait_for_a_retry() {
    let (harness, id) = WebhookDeliveryHarness::with_delivery([Answer::WhenReleased(200)]).await;
    harness
        .shut_down_after(harness.worker().as_ref(), &id, harness.wait_sent(1))
        .await;

    let harness = WebhookDeliveryHarness::new([Answer::Status(500)]).await;
    let id = harness
        .queue(json!({"maxAttempts": 2, "minDelay": "1m"}))
        .await;
    harness
        .shut_down_after(
            harness.worker().as_ref(),
            &id,
            harness.wait_failed_attempt(&id),
        )
        .await;
    assert_eq!(harness.sent().len(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_delivery_cancelled_before_it_is_sent() {
    let (harness, id) = WebhookDeliveryHarness::with_delivery([]).await;
    let mut execution = harness.claim_task(&id).await;
    harness.request_deletion(&id).await;

    harness.execute(&mut execution).await;

    harness.assert_cancelled(&id).await;
    assert_eq!(harness.sent(), []);
    assert_eq!(harness.recorded_attempts().await, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_delivery_cancelled_while_sending_tells_how_it_ended() {
    let (harness, id) = WebhookDeliveryHarness::with_delivery([Answer::WhenReleased(200)]).await;
    let mut execution = harness.claim_task(&id).await;

    tokio::join!(harness.execute(&mut execution), async {
        harness.wait_sent(1).await;
        harness.request_deletion(&id).await;
        harness.release_answer();
    });

    assert_matches!(
        harness.outcome(&id).await,
        odf::metadata::tasks::TaskOutcome::Success(_)
    );
    harness.assert_cancellation_recorded(&id).await;
    assert!(harness.watermark().await.is_some());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_a_delivery_cancelled_while_waiting_for_a_retry() {
    let harness = WebhookDeliveryHarness::new([Answer::Status(500)]).await;
    let id = harness
        .queue(json!({"maxAttempts": 2, "minDelay": "1m"}))
        .await;
    let mut execution = harness.claim_task(&id).await;

    tokio::join!(harness.execute(&mut execution), async {
        harness.wait_failed_attempt(&id).await;
        harness.request_deletion(&id).await;
        harness
            .advance_clock_until_finished(&id, TaskExecution::CANCELLATION_CHECK_INTERVAL)
            .await;
    });

    harness.assert_cancelled(&id).await;
    assert_eq!(harness.sent().len(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_an_execution_that_lost_its_claim_records_nothing() {
    let (harness, id) = WebhookDeliveryHarness::with_delivery([Answer::WhenReleased(200)]).await;
    let mut execution = harness.claim_task(&id).await;
    let claim_token = *execution.attempt_id();
    let worker = harness.worker();

    let (end, ()) = tokio::join!(
        worker.execute(&mut execution, CancellationToken::new()),
        async {
            harness.wait_sent(1).await;
            harness.requeue(claim_token).await;
            harness.release_answer();
        }
    );

    assert_matches!(end, Err(TaskExecutionError::ClaimLost));
    assert_eq!(harness.recorded_status(&id).await, None);
    assert_eq!(harness.watermark().await, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_an_interrupted_record_is_redone_without_sending_again() {
    let (harness, id) = WebhookDeliveryHarness::with_delivery([Answer::Status(200)]).await;
    harness.request_deletion_during_next_finish(id);

    harness.run(&id).await;

    assert_matches!(
        harness.outcome(&id).await,
        odf::metadata::tasks::TaskOutcome::Success(_)
    );
    harness.assert_cancellation_recorded(&id).await;
    assert_eq!(harness.sent().len(), 1);
    assert_eq!(harness.recorded_status(&id).await, Some(200));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type SubscriptionChange = fn(&mut WebhookSubscription);

/// `WebhookDelivery` tasks of one enabled subscription of `alice/foo`, whose
/// receiver answers as scripted
#[oop::extend(BaseTaskServiceHarness, base)]
struct WebhookDeliveryHarness {
    base: BaseTaskServiceHarness,
    dataset: odf::metadata::datasets::DatasetHandle,
    subscription_id: WebhookSubscriptionID,
}

impl WebhookDeliveryHarness {
    const OWNER: &str = "alice";

    async fn new(answers: impl IntoIterator<Item = Answer>) -> Self {
        let base = BaseTaskServiceHarness::new_with_opts(BaseTaskServiceHarnessOpts {
            register_task_queue: |b| {
                b.add_value(TaskQueueScript::default());
                b.add::<ScriptedTaskQueueRepository>();
            },
            register_workers: Some(register_worker_dependencies),
            register_additional_dependencies: Some(Self::register_webhooks),
            transactional: true,
            fake_time: true,
            ..BaseTaskServiceHarnessOpts::default()
        })
        .await;
        let dataset = base.add_dataset(Self::OWNER, "foo").await;

        let harness = Self {
            base,
            dataset,
            subscription_id: WebhookSubscriptionID::new(Uuid::new_v4()),
        };
        harness.sender().answers.lock().unwrap().extend(answers);
        harness
            .create_subscription(harness.dataset.did.clone())
            .await;
        harness
    }

    /// With a delivery that has no retry policy, admitted
    async fn with_delivery(answers: impl IntoIterator<Item = Answer>) -> (Self, ResourceID) {
        let harness = Self::new(answers).await;
        let id = harness.queue(json!({})).await;
        (harness, id)
    }

    fn register_webhooks(b: &mut CatalogBuilder) {
        b.add::<WebhookDeliveryServiceImpl>()
            .add::<WebhookSubscriptionQueryServiceImpl>()
            .add::<WebhookSignerImpl>()
            .add::<WebhookSecretGeneratorImpl>()
            .add::<InMemoryWebhookSubscriptionEventStore>()
            .add::<InMemoryWebhookDeliveryRepository>()
            .add::<InMemoryWebhookWatermarkRepository>()
            .add_value(WebhooksConfig::default())
            .add_value(ScriptedWebhookSender::default())
            .bind::<dyn WebhookSender, ScriptedWebhookSender>();
    }

    fn target_url() -> Url {
        Url::parse("https://example.com/hook?token=secret").unwrap()
    }

    fn get<T: ?Sized + Send + Sync + 'static>(&self) -> Arc<T> {
        self.catalog().get_one().unwrap()
    }

    fn sender(&self) -> Arc<ScriptedWebhookSender> {
        self.get()
    }

    fn worker(&self) -> Arc<WebhookDeliveryTaskWorker> {
        self.get()
    }

    async fn create_subscription(&self, dataset_id: odf::DatasetID) {
        let secret = self
            .get::<dyn WebhookSecretGenerator>()
            .generate_secret()
            .unwrap();
        let mut subscription = WebhookSubscription::new(
            self.subscription_id,
            Self::target_url(),
            WebhookSubscriptionLabel::try_new("test").unwrap(),
            Some(dataset_id),
            vec![WebhookEventTypeCatalog::dataset_ref_updated()],
            secret,
        );
        subscription.enable().unwrap();
        subscription
            .save(self.get::<dyn WebhookSubscriptionEventStore>().as_ref())
            .await
            .unwrap();
    }

    async fn change_subscription(&self, change: SubscriptionChange) {
        let event_store = self.get::<dyn WebhookSubscriptionEventStore>();
        let mut subscription =
            WebhookSubscription::load(&self.subscription_id, event_store.as_ref())
                .await
                .unwrap();
        change(&mut subscription);
        subscription.save(event_store.as_ref()).await.unwrap();
    }

    /// Applies a delivery with the retry policy and has it admitted
    async fn queue(&self, retry_policy: serde_json::Value) -> ResourceID {
        self.queue_for(&self.dataset, retry_policy).await
    }

    /// Has `actor` apply a delivery with the retry policy, and has it admitted
    async fn queue_as(&self, actor: &str, retry_policy: serde_json::Value) -> ResourceID {
        let spec = self.spec(&self.dataset, retry_policy);
        let task = self.apply_task(actor, None, None, spec).await;
        let id = *task.unwrap().expect_applied().state.id();
        self.settle().await;
        id
    }

    /// [`Self::queue`] with a target that need not be the subscription's dataset
    async fn queue_for(
        &self,
        dataset: &odf::metadata::datasets::DatasetHandle,
        retry_policy: serde_json::Value,
    ) -> ResourceID {
        let spec = self.spec(dataset, retry_policy);
        let task = self.apply_task_as_node(Self::OWNER, spec).await;
        self.settle().await;
        *task.id()
    }

    /// A delivery in its stored form, as the deliver flow builds it, with the
    /// watermark it reaches
    fn spec(
        &self,
        dataset: &odf::metadata::datasets::DatasetHandle,
        retry_policy: serde_json::Value,
    ) -> serde_json::Value {
        let mut spec = json!({
            "kind": KamuTaskKind::WebhookDelivery.uri(),
            "target": odf::metadata::serde::yaml::datasets::DatasetHandle::from(dataset.clone()),
            "subscription": self.subscription_id.as_ref(),
            "eventType": "DATASET.REF.UPDATED",
            "payload": {"key": "value"},
            "watermark": {"position": 1},
        });
        spec["retryPolicy"] = retry_policy;
        spec
    }

    async fn run(&self, id: &ResourceID) {
        self.run_with(self.worker().as_ref(), id).await;
    }

    /// Runs a claimed delivery to its end
    async fn execute(&self, execution: &mut TaskExecution) {
        self.worker()
            .execute(execution, CancellationToken::new())
            .await
            .unwrap();
        self.settle().await;
    }

    /// Runs the delivery while the clock moves on, through its waits
    async fn run_on_a_running_clock(&self, id: &ResourceID) {
        tokio::join!(
            self.run(id),
            self.advance_clock_until_finished(id, TimeDelta::seconds(10)),
        );
    }

    /// Runs the delivery, calls `change` once an attempt has failed, then moves
    /// the clock on through the wait for the retry
    async fn run_changing_before_retry(&self, id: &ResourceID, change: impl FnOnce()) {
        let mut execution = self.claim_task(id).await;
        tokio::join!(self.execute(&mut execution), async {
            self.wait_failed_attempt(id).await;
            change();
            self.advance_clock_until_finished(id, TimeDelta::seconds(10))
                .await;
        });
    }

    async fn advance_clock_until_finished(&self, id: &ResourceID, step: TimeDelta) {
        Self::wait_until(async || {
            self.advance_clock(step);
            self.status(id).await == odf::metadata::tasks::TaskStatus::Finished
        })
        .await;
    }

    async fn wait_until(condition: impl AsyncFn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition().await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    fn sent(&self) -> Vec<SentWebhook> {
        self.sender().sent.borrow().clone()
    }

    async fn wait_sent(&self, count: usize) {
        self.sender()
            .sent
            .subscribe()
            .wait_for(|sent| sent.len() >= count)
            .await
            .unwrap();
    }

    /// Lets [`Answer::WhenReleased`] answer
    fn release_answer(&self) {
        self.sender().released.notify_one();
    }

    /// Takes the claim away from its execution: the task is queued again
    async fn requeue(&self, claim_token: ClaimToken) {
        in_committed_transaction(self.catalog(), |catalog| async move {
            catalog
                .get_one::<dyn TaskQueueRepository>()
                .unwrap()
                .requeue(&claim_token, false)
                .await
                .unwrap();
        })
        .await;
    }

    async fn maybe_progress(&self, id: &ResourceID) -> Option<WebhookDeliveryProgress> {
        self.task(id)
            .await
            .status()
            .conditions
            .get::<WebhookDeliveryProgress>()
            .transpose()
            .unwrap()
    }

    async fn progress(&self, id: &ResourceID) -> WebhookDeliveryProgress {
        self.maybe_progress(id).await.unwrap()
    }

    async fn wait_failed_attempt(&self, id: &ResourceID) {
        Self::wait_until(async || {
            self.maybe_progress(id)
                .await
                .is_some_and(|progress| progress.failed_attempts > 0)
        })
        .await;
    }

    async fn assert_accepted(&self, id: &ResourceID, attempts: u32, response_status: u16) {
        assert_eq!(
            self.result::<WebhookDeliveryResultPayload>(id).await,
            WebhookDeliveryResultPayload {
                attempts,
                response_status,
            }
        );
    }

    async fn assert_cancellation_recorded(&self, id: &ResourceID) {
        let task = self.task(id).await;
        let timing = BaseTaskServiceHarness::lifecycle(&task).timing;
        assert!(timing.cancellation_requested_at.is_some());
    }

    /// The response status on the record of the latest attempt
    async fn recorded_status(&self, id: &ResourceID) -> Option<u16> {
        let attempt_id = WebhookDeliveryID::new(self.progress(id).await.attempt_id);
        self.get::<dyn WebhookDeliveryRepository>()
            .get_by_webhook_delivery_id(attempt_id)
            .await
            .unwrap()
            .unwrap()
            .response
            .map(|response| response.status_code.as_u16())
    }

    async fn recorded_attempts(&self) -> usize {
        self.get::<dyn WebhookDeliveryRepository>()
            .list_by_subscription_id(
                self.subscription_id,
                PaginationOpts {
                    limit: 100,
                    offset: 0,
                },
            )
            .await
            .unwrap()
            .len()
    }

    async fn watermark(&self) -> Option<WebhookWatermark> {
        self.get::<dyn WebhookWatermarkRepository>()
            .find_watermark(
                self.subscription_id,
                &WebhookEventTypeCatalog::dataset_ref_updated(),
            )
            .await
            .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

enum Answer {
    Status(u16),
    Fails(WebhookSendError),
    /// After [`WebhookDeliveryHarness::release_answer`]
    WhenReleased(u16),
}

/// What the receiver deduplicates deliveries by
#[derive(Debug, Clone, PartialEq, Eq)]
struct SentWebhook {
    delivery_id: String,
    attempt: String,
}

impl SentWebhook {
    fn new(task_id: &ResourceID, attempt: u32) -> Self {
        Self {
            delivery_id: task_id.to_string(),
            attempt: attempt.to_string(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Records what is sent, and gives one scripted answer to each
#[derive(Default)]
struct ScriptedWebhookSender {
    answers: Mutex<VecDeque<Answer>>,
    sent: watch::Sender<Vec<SentWebhook>>,
    released: Notify,
}

impl ScriptedWebhookSender {
    fn response(status: u16) -> WebhookResponse {
        WebhookResponse::new(
            http::StatusCode::from_u16(status).unwrap(),
            http::HeaderMap::new(),
            String::new(),
            Utc::now(),
        )
    }
}

#[async_trait::async_trait]
impl WebhookSender for ScriptedWebhookSender {
    async fn send_webhook(
        &self,
        _target_url: Url,
        _payload_bytes: bytes::Bytes,
        headers: http::HeaderMap,
    ) -> Result<WebhookResponse, WebhookSendError> {
        let header = |name| headers[name].to_str().unwrap().to_string();
        let sent = SentWebhook {
            delivery_id: header(HEADER_WEBHOOK_DELIVERY_ID),
            attempt: header(HEADER_WEBHOOK_DELIVERY_ATTEMPT),
        };
        let answer = self.answers.lock().unwrap().pop_front();
        self.sent.send_modify(|all| all.push(sent));

        match answer.expect("no answer scripted") {
            Answer::Status(status) => Ok(Self::response(status)),
            Answer::Fails(err) => Err(err),
            Answer::WhenReleased(status) => {
                self.released.notified().await;
                Ok(Self::response(status))
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
