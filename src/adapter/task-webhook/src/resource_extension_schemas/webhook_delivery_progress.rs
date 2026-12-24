// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::{
    ResourceConditionSchemaMeta,
    ResourceExtensionApplicationMeta,
    ResourceExtensionKind,
};
use kamu_resources_services::ResourceExtensionSchemaSpec;
use kamu_task_system::TaskResource;

use crate::{
    TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_DOC,
    TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_URI,
    WebhookDeliveryProgress,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The condition of [`WebhookDeliveryProgress`] on tasks. Only the worker of
/// the task reads it, so it is not carried in messages
pub struct WebhookDeliveryProgressConditionSchema;

impl ResourceExtensionSchemaSpec for WebhookDeliveryProgressConditionSchema {
    type Value = WebhookDeliveryProgress;

    const SCHEMA_ID: &'static str = TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> =
        Some(TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_DOC);
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] =
        TaskResource::CONDITION_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: false,
        max_serialized_size: Some(1024),
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
