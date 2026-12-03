// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::marker::PhantomData;

use odf::metadata::resources::ResourceExtensionType as _;

use crate::domain::{
    ResourceConditionSchemaMeta,
    ResourceExtensionApplicationMeta,
    ResourceExtensionKind,
    ResourceExtensionSchemaDispatcher,
    ResourceExtensionSchemaMeta,
    ResourceExtensionValueError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Describes one extension schema: the value type its entries are validated
/// as and the registration [`ResourceExtensionSchemaDispatcherImpl`] declares.
/// Implemented by a marker type, one per schema.
pub trait ResourceExtensionSchemaSpec: Send + Sync + 'static {
    type Value: odf::metadata::resources::ResourceExtensionType;

    const SCHEMA_ID: &'static str;

    const KIND: ResourceExtensionKind;

    /// JSON schema of a Kamu-defined extension. `None` for one defined by ODF,
    /// whose schema lives in the ODF spec
    const DOCUMENT: Option<&'static str>;

    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta];

    /// `Some` for a condition schema and `None` for any other kind
    const CONDITION: Option<ResourceConditionSchemaMeta>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The extension schema dispatcher of the schema `S` describes: register one
/// per schema, `b.add::<ResourceExtensionSchemaDispatcherImpl<S>>()`
#[dill::component(pub)]
#[dill::interface(dyn ResourceExtensionSchemaDispatcher)]
#[dill::meta(ResourceExtensionSchemaMeta {
    schema_id: S::SCHEMA_ID,
    kind: S::KIND,
    document: S::DOCUMENT,
    applications: S::APPLICATIONS,
    condition: S::CONDITION,
})]
pub struct ResourceExtensionSchemaDispatcherImpl<S: ResourceExtensionSchemaSpec> {
    _phantom: PhantomData<fn() -> S>,
}

impl<S: ResourceExtensionSchemaSpec> ResourceExtensionSchemaDispatcher
    for ResourceExtensionSchemaDispatcherImpl<S>
{
    fn value_type_uri(&self) -> &'static str {
        S::Value::type_uri_str()
    }

    fn parse_value(
        &self,
        value: &serde_json::Value,
    ) -> Result<odf::metadata::resources::ResourceExtensionValue, ResourceExtensionValueError> {
        let value =
            S::Value::from_json(value.clone()).map_err(ResourceExtensionValueError::from_error)?;
        Ok(odf::metadata::resources::ResourceExtensionValue::Typed(
            Box::new(value),
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
