// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use database_common_macros::transactional_method1;
use kamu_datasets::DatasetRegistry;
use kamu_task_system::*;

use super::task_planning::resolve_task_dataset;
use crate::{LogicalPlanDatasetVerify, TaskDefinitionDatasetVerify};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Prepares verification tasks: a dataset deleted before the task starts fails
/// it here
#[dill::component(pub)]
#[dill::interface(dyn TaskDefinitionPlanner)]
#[dill::meta(TaskDefinitionPlannerMeta {
    logic_plan_type: LogicalPlanDatasetVerify::TYPE_ID,
})]
pub struct VerifyDatasetTaskPlanner {
    catalog: dill::Catalog,
}

impl VerifyDatasetTaskPlanner {
    #[transactional_method1(dataset_registry: Arc<dyn DatasetRegistry>)]
    async fn resolve_target(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<odf::DatasetHandle, PrepareTaskDefinitionError> {
        resolve_task_dataset(dataset_registry.as_ref(), dataset_id).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl TaskDefinitionPlanner for VerifyDatasetTaskPlanner {
    async fn prepare_task_definition(
        &self,
        _task_id: TaskID,
        logical_plan: &LogicalPlan,
    ) -> Result<TaskDefinition, PrepareTaskDefinitionError> {
        assert_eq!(
            logical_plan.plan_type,
            LogicalPlanDatasetVerify::TYPE_ID,
            "VerifyDatasetTaskPlanner received an unsupported logical plan type: {logical_plan:?}",
        );

        let args = LogicalPlanDatasetVerify::from_logical_plan(logical_plan)?;
        let target = self.resolve_target(&args.dataset_id).await?;

        Ok(TaskDefinition::new(TaskDefinitionDatasetVerify {
            target,
            replay_transform: args.replay_transform,
        }))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
