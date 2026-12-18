// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::CatalogBuilder;
use kamu_resources::{
    ResourceConditionSchemaMeta,
    ResourceExtensionApplicationMeta,
    ResourceExtensionKind,
    ResourceExtensionScopeMeta,
    ResourceSchemaProvider,
};
use kamu_resources_services::{ResourceExtensionSchemaDispatcherImpl, ResourceExtensionSchemaSpec};
use kamu_task_system::{
    TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_DOC,
    TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_URI,
    TASK_CONDITION_TIMING_SCHEMA_DOC,
    TASK_CONDITION_TIMING_SCHEMA_URI,
    TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_DOC,
    TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_URI,
    TaskExecutionIdentity,
    TaskResource,
    TaskTiming,
    WebhookDeliveryProgress,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const TASK_CONDITION_STATUS_SCHEMA_URI: &str =
    "https://opendatafabric.org/schemas/tasks/v1alpha1/TaskStatus";
const TASK_CONDITION_OUTCOME_SCHEMA_URI: &str =
    "https://opendatafabric.org/schemas/tasks/v1alpha1/TaskOutcome";
const TASK_CONDITION_PLAN_SCHEMA_URI: &str =
    "https://opendatafabric.org/schemas/tasks/v1alpha1/TaskPlan";

const TASK_CONDITION_APPLICATIONS: &[ResourceExtensionApplicationMeta] =
    &[ResourceExtensionApplicationMeta {
        scope: ResourceExtensionScopeMeta::ResourceType {
            schema: TaskResource::SCHEMA_STR,
        },
        preferred_name: None,
        aliases: &[],
    }];

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TaskStatusConditionSchema;

impl ResourceExtensionSchemaSpec for TaskStatusConditionSchema {
    type Value = odf::metadata::tasks::TaskStatus;

    const SCHEMA_ID: &'static str = TASK_CONDITION_STATUS_SCHEMA_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> = None;
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = TASK_CONDITION_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: true,
        max_serialized_size: Some(1024),
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Carries a success's result or a failure's error, which kinds define
pub struct TaskOutcomeConditionSchema;

impl ResourceExtensionSchemaSpec for TaskOutcomeConditionSchema {
    type Value = odf::metadata::tasks::TaskOutcome;

    const SCHEMA_ID: &'static str = TASK_CONDITION_OUTCOME_SCHEMA_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> = None;
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = TASK_CONDITION_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: true,
        max_serialized_size: None,
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Not carried in messages: a plan matters to the worker that runs it and to
/// people inspecting the task, not to other contexts
pub struct TaskPlanConditionSchema;

impl ResourceExtensionSchemaSpec for TaskPlanConditionSchema {
    type Value = odf::metadata::tasks::TaskPlan;

    const SCHEMA_ID: &'static str = TASK_CONDITION_PLAN_SCHEMA_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> = None;
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = TASK_CONDITION_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: false,
        max_serialized_size: Some(64 * 1024),
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TaskTimingConditionSchema;

impl ResourceExtensionSchemaSpec for TaskTimingConditionSchema {
    type Value = TaskTiming;

    const SCHEMA_ID: &'static str = TASK_CONDITION_TIMING_SCHEMA_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> = Some(TASK_CONDITION_TIMING_SCHEMA_DOC);
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = TASK_CONDITION_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: true,
        max_serialized_size: Some(1024),
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TaskExecutionIdentityConditionSchema;

impl ResourceExtensionSchemaSpec for TaskExecutionIdentityConditionSchema {
    type Value = TaskExecutionIdentity;

    const SCHEMA_ID: &'static str = TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> = Some(TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_DOC);
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = TASK_CONDITION_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: true,
        max_serialized_size: Some(4 * 1024),
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Not carried in messages, as [`TaskPlanConditionSchema`]
pub struct WebhookDeliveryProgressConditionSchema;

impl ResourceExtensionSchemaSpec for WebhookDeliveryProgressConditionSchema {
    type Value = WebhookDeliveryProgress;

    const SCHEMA_ID: &'static str = TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> =
        Some(TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_DOC);
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = TASK_CONDITION_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: false,
        max_serialized_size: Some(1024),
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn register_task_condition_schema_dispatchers(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<ResourceExtensionSchemaDispatcherImpl<TaskStatusConditionSchema>>();
    catalog_builder.add::<ResourceExtensionSchemaDispatcherImpl<TaskOutcomeConditionSchema>>();
    catalog_builder.add::<ResourceExtensionSchemaDispatcherImpl<TaskPlanConditionSchema>>();
    catalog_builder.add::<ResourceExtensionSchemaDispatcherImpl<TaskTimingConditionSchema>>();
    catalog_builder
        .add::<ResourceExtensionSchemaDispatcherImpl<TaskExecutionIdentityConditionSchema>>();
    catalog_builder
        .add::<ResourceExtensionSchemaDispatcherImpl<WebhookDeliveryProgressConditionSchema>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use odf::metadata::resources::ResourceExtensionType as _;
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn test_odf_condition_ids_match_their_types() {
        assert_eq!(
            TASK_CONDITION_STATUS_SCHEMA_URI,
            odf::metadata::tasks::TaskStatus::type_uri_str()
        );
        assert_eq!(
            TASK_CONDITION_OUTCOME_SCHEMA_URI,
            odf::metadata::tasks::TaskOutcome::type_uri_str()
        );
        assert_eq!(
            TASK_CONDITION_PLAN_SCHEMA_URI,
            odf::metadata::tasks::TaskPlan::type_uri_str()
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
