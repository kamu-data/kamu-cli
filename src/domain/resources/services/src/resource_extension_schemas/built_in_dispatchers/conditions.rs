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
    RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI,
    ReconciliationErrorCondition,
    ResourceConditionSchemaMeta,
    ResourceExtensionApplicationMeta,
    ResourceExtensionKind,
    ResourceExtensionScopeMeta,
};

use crate::{ResourceExtensionSchemaDispatcherImpl, ResourceExtensionSchemaSpec};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const CONDITION_APPLICATIONS: &[ResourceExtensionApplicationMeta] =
    &[ResourceExtensionApplicationMeta {
        scope: ResourceExtensionScopeMeta::AnyResource,
        preferred_name: None,
        aliases: &[],
    }];

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ReconciliationErrorConditionSchema;

impl ResourceExtensionSchemaSpec for ReconciliationErrorConditionSchema {
    type Value = ReconciliationErrorCondition;

    const SCHEMA_ID: &'static str = RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> = None;
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = CONDITION_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        // Written by the framework's own transitions, never by a condition patch
        max_serialized_size: 16 * 1024,
        carried: true,
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_built_in_condition_schema_dispatchers(catalog_builder: &mut CatalogBuilder) {
    catalog_builder
        .add::<ResourceExtensionSchemaDispatcherImpl<ReconciliationErrorConditionSchema>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
