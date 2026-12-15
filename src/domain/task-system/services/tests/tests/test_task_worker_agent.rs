// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use kamu_task_system::TaskKind;
use pretty_assertions::assert_eq;

use crate::tests::utils::{
    AgentFailure,
    ClaimFailure,
    HookFailure,
    LifecycleCall,
    ProbeKind,
    TaskWorkerAgentHarness,
    WorkerCommand,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_runs_up_to_concurrency() {
    let harness = TaskWorkerAgentHarness::new(2);
    let first = harness.enqueue("Probe", None).await;
    let second = harness.enqueue("Probe", None).await;
    let third = harness.enqueue("Probe", None).await;

    let agent = harness.start_agent::<ProbeKind>();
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
    let harness = TaskWorkerAgentHarness::new(1);
    let task_id = harness.enqueue("Probe", None).await;

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(task_id, 1).await;
    harness.command(task_id, WorkerCommand::Fail);
    harness.wait_call(&LifecycleCall::Errored(task_id)).await;

    agent.stop().await.unwrap();
    assert_eq!(
        harness.calls(),
        vec![
            LifecycleCall::Claimed(task_id),
            LifecycleCall::Errored(task_id)
        ]
    );
    assert_eq!(harness.ended_total("Probe", "errored"), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_panic_reported_once_and_agent_keeps_running() {
    let harness = TaskWorkerAgentHarness::new(1);
    let task_id = harness.enqueue("Probe", None).await;

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(task_id, 1).await;
    harness.command(task_id, WorkerCommand::Panic);
    let panicked = LifecycleCall::Panicked(task_id, "scripted panic".to_string());
    harness.wait_call(&panicked).await;

    // Requeued by the panic hook, and claimed again by the same run
    harness.wait_started(task_id, 2).await;
    harness.command(task_id, WorkerCommand::Finish);
    harness.wait_executions_ended().await;

    agent.stop().await.unwrap();
    assert_eq!(
        harness.calls(),
        vec![
            LifecycleCall::Claimed(task_id),
            panicked,
            LifecycleCall::Claimed(task_id),
        ]
    );
    assert_eq!(harness.ended_total("Probe", "panicked"), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_shutdown_gives_claims_back() {
    let harness = TaskWorkerAgentHarness::new(2);
    let first = harness.enqueue("Probe", None).await;
    let second = harness.enqueue("Probe", None).await;

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(first, 1).await;
    harness.wait_started(second, 1).await;

    agent.stop().await.unwrap();
    let calls = harness.calls();
    assert!(calls.contains(&LifecycleCall::ShutDown(first)));
    assert!(calls.contains(&LifecycleCall::ShutDown(second)));
    assert_eq!(harness.claimed("Probe").await, vec![]);
    assert_eq!(harness.queued_entries().await, 2);
    assert_eq!(harness.ended_total("Probe", "shut_down"), 2);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_next_run_releases_claims_of_an_aborted_run() {
    let harness = TaskWorkerAgentHarness::new(1);
    let task_id = harness.enqueue("Probe", None).await;
    harness.script().ignore_cancel(task_id);

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(task_id, 1).await;
    agent.abort().await;

    // The execution was aborted with its run, leaving its claim
    harness.wait_executions_ended().await;
    assert_eq!(harness.claimed("Probe").await.len(), 1);

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(task_id, 2).await;
    harness.command(task_id, WorkerCommand::Finish);
    harness.wait_executions_ended().await;

    agent.stop().await.unwrap();
    assert_eq!(
        harness.calls(),
        vec![
            LifecycleCall::Claimed(task_id),
            LifecycleCall::Abandoned(task_id),
            LifecycleCall::Claimed(task_id),
        ]
    );
    assert_eq!(harness.ended_total("Probe", "abandoned"), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
async fn test_next_run_waits_for_executions_of_an_aborted_run() {
    let harness = TaskWorkerAgentHarness::new(1);
    let task_id = harness.enqueue("Probe", None).await;
    harness.script().hold(task_id);

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(task_id, 1).await;
    agent.abort().await;

    // The aborted execution still runs, so its claim is not abandoned yet
    let agent = harness.start_agent::<ProbeKind>();
    harness.let_agents_go_idle().await;
    assert!(!harness.calls().contains(&LifecycleCall::Abandoned(task_id)));

    harness.script().release(task_id);
    harness.wait_call(&LifecycleCall::Abandoned(task_id)).await;
    harness.wait_started(task_id, 2).await;
    harness.command(task_id, WorkerCommand::Finish);
    harness.wait_executions_ended().await;

    agent.stop().await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_wakeup_claims_new_work() {
    let harness = TaskWorkerAgentHarness::new(1);
    let agent = harness.start_agent::<ProbeKind>();
    harness.let_agents_go_idle().await;

    // The fallback timeout is an hour: only the enqueue's signal wakes the agent
    let task_id = harness.enqueue("Probe", None).await;
    harness.wait_started(task_id, 1).await;

    agent.stop().await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_refused_claim_skipped_until_wakeup() {
    let harness = TaskWorkerAgentHarness::new(2);
    let refused = harness.enqueue("Probe", None).await;
    let next = harness.enqueue("Probe", None).await;
    harness.recorder().refuse(refused);

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(next, 1).await;
    harness.let_agents_go_idle().await;

    // Retried only on a wakeup: the start, and the listener's first wait, which
    // returns at once so that no write before it is missed
    let refusals = harness
        .calls()
        .iter()
        .filter(|call| **call == LifecycleCall::Refused(refused))
        .count();
    assert!((1..=2).contains(&refusals), "refused {refusals} times");
    assert_eq!(harness.starts_of(refused), 0);

    harness.recorder().accept(refused);
    harness.enqueue("Probe", Some("other")).await;
    harness.wait_started(refused, 1).await;

    agent.stop().await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_lost_claim_race_tries_next_candidate() {
    let harness = TaskWorkerAgentHarness::new(2);
    let lost = harness.enqueue("Probe", None).await;
    let next = harness.enqueue("Probe", None).await;
    harness.races().lose_next();

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(next, 1).await;

    // The lost entry waits for a wakeup, and its rolled-back claim held nothing
    harness.enqueue("Probe", Some("other")).await;
    harness.wait_started(lost, 1).await;

    agent.stop().await.unwrap();
    assert_eq!(harness.calls()[0], LifecycleCall::Claimed(next));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_shutdown_stops_claiming() {
    let harness = TaskWorkerAgentHarness::new(3);
    for _ in 0..3 {
        harness.enqueue("Probe", None).await;
    }
    harness.recorder().pause_claims();

    let agent = harness.start_agent::<ProbeKind>();
    harness
        .wait_until("a claim to wait", || {
            harness.recorder().paused_claims() == 1
        })
        .await;
    agent.request_stop();
    harness.recorder().resume_claims();

    agent.stop().await.unwrap();
    assert_eq!(harness.script().started().len(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_completions_do_not_hold_back_the_wakeup_wait() {
    let harness = TaskWorkerAgentHarness::with_listening_timeout(1, Duration::from_millis(50));
    let mut task_ids = Vec::new();
    for _ in 0..30 {
        task_ids.push(harness.enqueue("Probe", None).await);
    }

    let agent = harness.start_agent::<ProbeKind>();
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
async fn test_failed_claim_retried_at_next_wakeup() {
    let harness = TaskWorkerAgentHarness::new(1);
    harness.fail_next_claim(ClaimFailure::Error);
    let task_id = harness.enqueue("Probe", None).await;

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(task_id, 1).await;

    agent.stop().await.unwrap();
    assert_eq!(harness.loop_errors_total("Probe"), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_failed_claim_does_not_hold_back_other_entries() {
    let harness = TaskWorkerAgentHarness::new(1);
    harness.fail_next_claim(ClaimFailure::Error);
    let failing = harness.enqueue("Probe", None).await;
    let next = harness.enqueue("Probe", None).await;

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(next, 1).await;
    assert_eq!(harness.starts_of(failing), 0);

    agent.stop().await.unwrap();
    assert_eq!(harness.loop_errors_total("Probe"), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_interrupted_claim_tried_again_at_once() {
    let harness = TaskWorkerAgentHarness::new(1);
    harness.fail_next_claim(ClaimFailure::Interrupted);
    let task_id = harness.enqueue("Probe", None).await;

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(task_id, 1).await;

    agent.stop().await.unwrap();
    assert_eq!(harness.loop_errors_total("Probe"), 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_interrupted_hook_called_again() {
    let harness = TaskWorkerAgentHarness::new(2);
    let failing = harness.enqueue("Probe", None).await;
    let healthy = harness.enqueue("Probe", None).await;
    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(healthy, 1).await;

    harness.recorder().fail_next_hook(HookFailure::Interrupted);
    harness.command(failing, WorkerCommand::Fail);
    harness.wait_call(&LifecycleCall::Errored(failing)).await;

    // The run went on, with its other execution
    harness.command(healthy, WorkerCommand::Finish);
    harness.wait_executions_ended().await;
    agent.stop().await.unwrap();
    assert_eq!(harness.starts_of(healthy), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_failing_hook_fails_the_run() {
    let harness = TaskWorkerAgentHarness::new(1);
    let task_id = harness.enqueue("Probe", None).await;

    let agent = harness.start_agent::<ProbeKind>();
    harness.wait_started(task_id, 1).await;
    harness.recorder().fail_next_hook(HookFailure::Error);
    harness.command(task_id, WorkerCommand::Fail);

    assert!(agent.join().await.is_err());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_host_restarts_agent_after_error() {
    TaskWorkerAgentHarness::new(2)
        .check_host_restarts_failed_agent(AgentFailure::HookError)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_host_restarts_agent_after_panic() {
    TaskWorkerAgentHarness::new(2)
        .check_host_restarts_failed_agent(AgentFailure::ClaimPanic)
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test]
fn test_registry_serves_registered_kinds() {
    let registry = TaskWorkerAgentHarness::new(1).registry();

    let serves = |kind: &str| registry.serves(&TaskKind::try_new(kind).unwrap());
    assert!(serves("Probe"));
    assert!(serves("Transform"));
    assert!(!serves("Compaction"));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
