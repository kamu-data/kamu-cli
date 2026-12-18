// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use kamu_task_system_services::testing::ClaimChange;
use pretty_assertions::assert_eq;

use crate::tests::utils::{AgentFailure, TaskWorkerAgentHarness, WorkerCommand};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_runs_up_to_concurrency() {
    let harness = TaskWorkerAgentHarness::new(2).await;
    let first = harness.enqueue_probe().await;
    let second = harness.enqueue_probe().await;
    let third = harness.enqueue_probe().await;

    let agent = harness.start_agent(&harness.probe_agent());
    harness.wait_started(second, 1).await;
    assert_eq!(harness.starts_of(third), 0);

    harness.command(first, WorkerCommand::Finish);
    harness.wait_started(third, 1).await;
    harness.command(second, WorkerCommand::Finish);
    harness.command(third, WorkerCommand::Finish);
    harness.wait_executions_ended().await;

    agent.stop().await.unwrap();
    assert_eq!(harness.script().max_running(), 2);
    assert_eq!(harness.queued_entries().await, 0);
    assert_eq!(harness.ended_total("Probe", "finished"), 3);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_error_reported_once() {
    let harness = TaskWorkerAgentHarness::new(1).await;
    let task_id = harness.enqueue_probe().await;

    let agent = harness.start_agent(&harness.probe_agent());
    harness.wait_started(task_id, 1).await;
    harness.command(task_id, WorkerCommand::Fail);
    harness
        .wait_claim_change(ClaimChange::Completed(task_id))
        .await;

    agent.stop().await.unwrap();
    assert_eq!(
        harness.claim_changes(),
        vec![
            ClaimChange::Claimed(task_id),
            ClaimChange::Completed(task_id)
        ]
    );
    assert_eq!(harness.ended_total("Probe", "errored"), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_panic_reported_once_and_agent_keeps_running() {
    let harness = TaskWorkerAgentHarness::new(1).await;
    let task_id = harness.enqueue_probe().await;

    let agent = harness.start_agent(&harness.probe_agent());
    harness.wait_started(task_id, 1).await;
    harness.command(task_id, WorkerCommand::Panic);

    // Requeued, and claimed again by the same run
    harness.wait_started(task_id, 2).await;
    harness.command(task_id, WorkerCommand::Finish);
    harness.wait_executions_ended().await;

    agent.stop().await.unwrap();
    assert_eq!(
        harness.claim_changes(),
        vec![
            ClaimChange::Claimed(task_id),
            ClaimChange::RequeuedAfterCrash(task_id),
            ClaimChange::Claimed(task_id),
            ClaimChange::Completed(task_id),
        ]
    );
    assert_eq!(harness.ended_total("Probe", "panicked"), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_shutdown_gives_claims_back() {
    let harness = TaskWorkerAgentHarness::new(2).await;
    let first = harness.enqueue_probe().await;
    let second = harness.enqueue_probe().await;

    let agent = harness.start_agent(&harness.probe_agent());
    harness.wait_started(first, 1).await;
    harness.wait_started(second, 1).await;

    agent.stop().await.unwrap();
    let changes = harness.claim_changes();
    assert!(changes.contains(&ClaimChange::Released(first)));
    assert!(changes.contains(&ClaimChange::Released(second)));
    assert_eq!(harness.claimed_probes().await, vec![]);
    assert_eq!(harness.queued_entries().await, 2);
    assert_eq!(harness.ended_total("Probe", "shut_down"), 2);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_next_run_releases_claims_of_an_aborted_run() {
    let harness = TaskWorkerAgentHarness::new(1).await;
    let task_id = harness.enqueue_probe().await;
    harness.script().ignore_shutdown(task_id);

    let probe_agent = harness.probe_agent();
    let agent = harness.start_agent(&probe_agent);
    harness.wait_started(task_id, 1).await;
    agent.abort().await;

    // The execution was aborted with its run, leaving its claim
    harness.wait_executions_ended().await;
    assert_eq!(harness.claimed_probes().await.len(), 1);

    let agent = harness.start_agent(&probe_agent);
    harness.wait_started(task_id, 2).await;
    harness.command(task_id, WorkerCommand::Finish);
    harness.wait_executions_ended().await;

    agent.stop().await.unwrap();
    assert_eq!(
        harness.claim_changes(),
        vec![
            ClaimChange::Claimed(task_id),
            ClaimChange::RequeuedAfterCrash(task_id),
            ClaimChange::Claimed(task_id),
            ClaimChange::Completed(task_id),
        ]
    );
    assert_eq!(harness.ended_total("Probe", "abandoned"), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
async fn test_next_run_waits_for_executions_of_an_aborted_run() {
    let harness = TaskWorkerAgentHarness::new(1).await;
    let task_id = harness.enqueue_probe().await;
    harness.script().hold(task_id);

    let probe_agent = harness.probe_agent();
    let agent = harness.start_agent(&probe_agent);
    harness.wait_started(task_id, 1).await;
    agent.abort().await;

    // The aborted execution still runs, so its claim is not abandoned yet
    let agent = harness.start_agent(&probe_agent);
    harness.let_agents_go_idle().await;
    assert!(
        !harness
            .claim_changes()
            .contains(&ClaimChange::RequeuedAfterCrash(task_id))
    );

    harness.script().release(task_id);
    harness
        .wait_claim_change(ClaimChange::RequeuedAfterCrash(task_id))
        .await;
    harness.wait_started(task_id, 2).await;
    harness.command(task_id, WorkerCommand::Finish);
    harness.wait_executions_ended().await;

    agent.stop().await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_wakeup_claims_new_work() {
    let harness = TaskWorkerAgentHarness::new(1).await;
    let agent = harness.start_agent(&harness.probe_agent());
    harness.let_agents_go_idle().await;

    // The fallback timeout is an hour: only the enqueue's signal wakes the agent
    let task_id = harness.enqueue_probe().await;
    harness.wait_started(task_id, 1).await;

    agent.stop().await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_refused_claim_skipped_until_wakeup() {
    let harness = TaskWorkerAgentHarness::new(2).await;
    let refused = harness.enqueue_probe().await;
    let next = harness.enqueue_probe().await;
    // Not processed by the controller, so the task stays queued
    harness.request_deletion(&refused).await;

    let agent = harness.start_agent(&harness.probe_agent());
    harness.wait_started(next, 1).await;
    harness.let_agents_go_idle().await;

    // Retried only on a wakeup: the start, and the listener's first wait, which
    // returns at once so that no write before it is missed
    let claims = harness
        .claim_changes()
        .iter()
        .filter(|change| **change == ClaimChange::Claimed(refused))
        .count();
    assert!((1..=2).contains(&claims), "claimed {claims} times");
    assert_eq!(harness.starts_of(refused), 0);

    agent.stop().await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_lost_claim_race_tries_next_candidate() {
    let harness = TaskWorkerAgentHarness::new(2).await;
    let lost = harness.enqueue_probe().await;
    let next = harness.enqueue_probe().await;
    harness.queue_script().lose_next_claim();

    let agent = harness.start_agent(&harness.probe_agent());
    harness.wait_started(next, 1).await;

    // The lost entry waits for a wakeup, and its rolled-back claim held nothing
    harness.enqueue_probe().await;
    harness.wait_started(lost, 1).await;

    agent.stop().await.unwrap();
    assert_eq!(harness.claim_changes()[0], ClaimChange::Claimed(next));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_shutdown_stops_claiming() {
    let harness = TaskWorkerAgentHarness::new(3).await;
    for _ in 0..3 {
        harness.enqueue_probe().await;
    }
    harness.queue_script().pause_claims();

    let agent = harness.start_agent(&harness.probe_agent());
    harness
        .wait_until("a claim to wait", || {
            harness.queue_script().paused_claims() == 1
        })
        .await;
    agent.request_stop();
    harness.queue_script().resume_claims();

    agent.stop().await.unwrap();
    assert_eq!(harness.script().started().len(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_completions_do_not_hold_back_the_wakeup_wait() {
    let harness =
        TaskWorkerAgentHarness::with_listening_timeout(1, Duration::from_millis(50)).await;
    let mut task_ids = Vec::new();
    for _ in 0..30 {
        task_ids.push(harness.enqueue_probe().await);
    }

    let agent = harness.start_agent(&harness.probe_agent());
    // Back-to-back completions, faster than the fallback timeout
    for task_id in task_ids.iter().take(25) {
        harness.wait_started(*task_id, 1).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        harness.command(*task_id, WorkerCommand::Finish);
    }

    // Read on the timeout despite the completions
    assert!(harness.queued_gauge("Probe") < 20);
    agent.stop().await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_failed_start_is_retried_at_next_wakeup_after_other_entries() {
    let harness = TaskWorkerAgentHarness::new(1).await;
    let failing = harness.enqueue_probe_without_task().await;
    let first = harness.enqueue_probe().await;

    let agent = harness.start_agent(&harness.probe_agent());
    harness.wait_started(first, 1).await;
    let errors = harness.loop_errors_total("Probe");
    assert!(errors > 0);

    // The enqueue's wakeup clears the skip list
    let second = harness.enqueue_probe().await;
    harness.command(first, WorkerCommand::Finish);
    harness.wait_started(second, 1).await;
    assert!(harness.loop_errors_total("Probe") > errors);
    assert_eq!(harness.starts_of(failing), 0);

    agent.stop().await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_failure_to_end_a_claim_fails_the_run() {
    let harness = TaskWorkerAgentHarness::new(1).await;
    let task_id = harness.enqueue_probe().await;

    let agent = harness.start_agent(&harness.probe_agent());
    harness.wait_started(task_id, 1).await;
    harness.queue_script().fail_next_completion();
    harness.command(task_id, WorkerCommand::Fail);

    assert!(agent.join().await.is_err());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_host_restarts_agent_after_error() {
    TaskWorkerAgentHarness::new(2)
        .await
        .check_host_restarts_failed_agent(AgentFailure::EndingError)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_host_restarts_agent_after_panic() {
    TaskWorkerAgentHarness::new(2)
        .await
        .check_host_restarts_failed_agent(AgentFailure::ClaimPanic)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
