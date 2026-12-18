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
    Description,
    RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_DOC,
    RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_URI,
    RESOURCE_ANNOTATION_DESCRIPTION_SHORT_NAME,
    ResourceConditionSchemaMeta,
    ResourceExtensionApplicationMeta,
    ResourceExtensionKind,
    ResourceExtensionScopeMeta,
};

use crate::{ResourceExtensionSchemaDispatcherImpl, ResourceExtensionSchemaSpec};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const DESCRIPTION_APPLICATIONS: &[ResourceExtensionApplicationMeta] =
    &[ResourceExtensionApplicationMeta {
        scope: ResourceExtensionScopeMeta::AnyResource,
        preferred_name: Some(RESOURCE_ANNOTATION_DESCRIPTION_SHORT_NAME),
        aliases: &[],
    }];

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct DescriptionAnnotationSchema;

impl ResourceExtensionSchemaSpec for DescriptionAnnotationSchema {
    type Value = Description;

    const SCHEMA_ID: &'static str = RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Annotation;
    const DOCUMENT: Option<&'static str> = Some(RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_DOC);
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = DESCRIPTION_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = None;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_built_in_annotation_schema_dispatchers(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<ResourceExtensionSchemaDispatcherImpl<DescriptionAnnotationSchema>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
