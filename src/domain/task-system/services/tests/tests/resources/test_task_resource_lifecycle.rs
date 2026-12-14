// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::Utc;
use kamu_resources::{
    DeclarativeResourceState,
    ResourceConditionUpdateError,
    ResourceConditionsPatch,
    ResourceLifecycleService,
};
use kamu_task_system::{TaskResource, TaskTiming};
use kamu_task_system_services::testing::BaseTaskServiceHarness;
use pretty_assertions::{assert_eq, assert_matches};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_applied_task_is_pending_with_a_generated_name() {
    let harness = BaseTaskServiceHarness::new().await;

    let task = harness.apply_probe_as_admin().await;

    assert_eq!(
        task.status()
            .conditions
            .get::<odf::metadata::tasks::TaskStatus>()
            .unwrap()
            .unwrap(),
        odf::metadata::tasks::TaskStatus::Pending
    );
    assert_eq!(
        task.headers().name.as_str(),
        format!("task-{}", task.headers().id)
    );
}

#[tokio::test]
async fn test_condition_patches_follow_the_task_lifecycle() {
    let harness = BaseTaskServiceHarness::new().await;
    let task = harness.apply_probe_as_admin().await;
    let lifecycle = harness
        .catalog()
        .get_one::<dyn ResourceLifecycleService<TaskResource>>()
        .unwrap();

    let skipped_queue =
        ResourceConditionsPatch::new().set(odf::metadata::tasks::TaskStatus::Running);
    assert_matches!(
        lifecycle
            .update_conditions(
                &task.headers().id,
                task.headers().status_generation,
                &skipped_queue
            )
            .await,
        Err(ResourceConditionUpdateError::Rejected(_))
    );

    let queued = ResourceConditionsPatch::new()
        .set(odf::metadata::tasks::TaskStatus::Queued)
        .set(TaskTiming {
            queued_at: Some(Utc::now()),
            ..Default::default()
        });
    let task = lifecycle
        .update_conditions(
            &task.headers().id,
            task.headers().status_generation,
            &queued,
        )
        .await
        .unwrap();
    assert_eq!(
        task.status()
            .conditions
            .get::<odf::metadata::tasks::TaskStatus>()
            .unwrap()
            .unwrap(),
        odf::metadata::tasks::TaskStatus::Queued
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
