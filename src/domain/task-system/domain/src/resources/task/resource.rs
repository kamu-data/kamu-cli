// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::LazyLock;

use chrono::TimeDelta;
use event_sourcing::*;
use kamu_resources::{
    DeclarativeResource,
    ResourceConditions,
    ResourceEventStore,
    ResourceExtensionApplicationMeta,
    ResourceExtensionScopeMeta,
    ResourceListColumnValueView,
    ResourcePresentation,
    ResourcePresentationDefinition,
    ResourceRetentionPolicy,
    ResourceSchemaProvider,
    ResourceSelectorName,
    ResourceSpecChangeRejectedError,
    ResourceStatus,
    ResourceStatusChangeRejectedError,
    ResourceStatusRules,
    TargetDatasetIdFn,
    TypeUri,
    empty_resource_conditions,
};

use crate::{
    TaskListColumns,
    TaskResourceSpec,
    TaskResourceSpecInput,
    TaskResourceState,
    TaskStatusRules,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A task as a resource: the immutable intent in its spec, everything learned
/// while executing it in its status conditions
#[derive(Aggregate, Debug)]
pub struct TaskResource(
    pub(crate) Aggregate<TaskResourceState, ResourceEventStore<TaskResourceState>>,
);

impl ResourceSchemaProvider for TaskResource {
    const SCHEMA_STR: &'static str = odf::metadata::tasks::Task::type_uri_str();

    fn type_uri() -> &'static TypeUri {
        static TASK_SCHEMA: LazyLock<TypeUri> =
            LazyLock::new(|| TypeUri::new_unchecked(TaskResource::SCHEMA_STR));
        &TASK_SCHEMA
    }
}

impl TaskResource {
    /// Where a condition of tasks applies: to resources of this type only, as
    /// every condition of the task system and of the crates of its kinds
    pub const CONDITION_APPLICATIONS: &'static [ResourceExtensionApplicationMeta] =
        &[ResourceExtensionApplicationMeta {
            scope: ResourceExtensionScopeMeta::ResourceType {
                schema: Self::SCHEMA_STR,
            },
            preferred_name: None,
            aliases: &[],
        }];
}

impl DeclarativeResource for TaskResource {
    type Spec = TaskResourceSpec;
    type SpecInput = TaskResourceSpecInput;
    type ResourceState = TaskResourceState;

    const GENERATES_NAMES: bool = true;
    const RETENTION_POLICY: Option<ResourceRetentionPolicy> =
        Some(ResourceRetentionPolicy::RetainFor(TimeDelta::days(7)));
    const TARGET_DATASET_ID: Option<TargetDatasetIdFn<TaskResourceSpec>> =
        Some(|spec| spec.target().map(|target| target.did.clone()));

    fn validate_spec_change(
        _current: &Self::Spec,
        _new: &Self::Spec,
    ) -> Result<(), ResourceSpecChangeRejectedError> {
        Err(ResourceSpecChangeRejectedError::immutable())
    }
}

impl ResourceStatusRules for TaskResource {
    fn initial_conditions(_spec: &TaskResourceSpecInput) -> ResourceConditions {
        let mut conditions = empty_resource_conditions();
        conditions.set(odf::metadata::tasks::TaskStatus::Pending);
        conditions
    }

    fn validate_status_change(
        old: &ResourceStatus,
        new: &ResourceStatus,
    ) -> Result<(), ResourceStatusChangeRejectedError> {
        TaskStatusRules::validate(old, new)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const SELECTOR_ALIASES: &[ResourceSelectorName] = &[
    ResourceSelectorName::new_unchecked_static("tasks"),
    ResourceSelectorName::new_unchecked_static("tk"),
];

impl ResourcePresentation for TaskResource {
    const PRESENTATION: ResourcePresentationDefinition = ResourcePresentationDefinition::new(
        ResourceSelectorName::new_unchecked_static("Task"),
        SELECTOR_ALIASES,
        TaskListColumns::DEFINITIONS,
    );

    fn list_column_values(state: &Self::ResourceState) -> Vec<ResourceListColumnValueView> {
        TaskListColumns::values(state)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
