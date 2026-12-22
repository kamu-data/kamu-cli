// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::component;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::{Principal, RequestOrigin};
use kamu_flow_system::{FLOW_AGENT_NAME, FlowEventStore, FlowID, FlowTaskResource};
use kamu_resources::{
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourceRejection,
    ApplyResourceUseCase,
    NonResourceOwner,
    ResourceHeadersInput,
    ResourceName,
};
use kamu_resources_services::request_creation_provenance;
use kamu_task_system::{TaskEventStore, TaskID, TaskResource};
use thiserror::Error;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Creates the `Task` resources that run the tasks of flows
#[component(pub)]
pub(crate) struct FlowTaskService {
    flow_event_store: Arc<dyn FlowEventStore>,
    task_event_store: Arc<dyn TaskEventStore>,
    apply_task_use_case: Arc<dyn ApplyResourceUseCase<TaskResource>>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl FlowTaskService {
    /// Creates the task on behalf of the node, owned by the flow. The numeric
    /// ID names the task in the flow's history, beside the IDs of legacy tasks
    pub(crate) async fn create_task(
        &self,
        flow_id: FlowID,
        task: FlowTaskResource,
    ) -> Result<(TaskID, odf::ResourceID), CreateFlowTaskError> {
        let flow_resource_id = self
            .flow_event_store
            .find_resource_id_of_flow(flow_id)
            .await?
            .ok_or_else(|| InternalError::new(format!("Flow {flow_id} has no resource ID")))?;

        let provenance = request_creation_provenance(
            &Principal::Node,
            &RequestOrigin::Internal {
                producer: FLOW_AGENT_NAME.to_string(),
                detail: Some(flow_id.to_string()),
            },
        )?;
        let headers = ResourceHeadersInput {
            account: Some(task.account.into()),
            ..Default::default()
        };
        let params = ApplyResourceParams {
            non_resource_owners: vec![NonResourceOwner {
                r#type: odf::metadata::flows::FlowRun::type_uri().clone(),
                id: flow_resource_id,
                name: ResourceName::new_unchecked(&format!("flow-{flow_id}")),
            }],
            ..ApplyResourceParams::new(headers, task.spec, provenance)
        };

        let task_resource_id = match self.apply_task_use_case.apply(params).await.int_err()? {
            ApplyResourceApplicationDecision::Applied(result) => result.id,
            ApplyResourceApplicationDecision::Rejected(rejection) => {
                return Err(CreateFlowTaskError::Rejected(rejection));
            }
        };
        let task_id = self.task_event_store.new_task_id().await?;

        Ok((task_id, task_resource_id))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why the task of a flow was not created
#[derive(Debug, Error)]
pub(crate) enum CreateFlowTaskError {
    /// Apply refused the task, which it will refuse again
    #[error("{}", .0.message)]
    Rejected(ApplyResourceRejection),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
