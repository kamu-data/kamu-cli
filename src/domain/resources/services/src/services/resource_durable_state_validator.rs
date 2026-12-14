// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use odf::metadata::resources::ResourceExtensionValue;

use crate::ResourceExtensionSchemaRegistry;
use crate::domain::{
    ResourceConditionSchemaMeta,
    ResourceDurableStateValidationError,
    ResourceExtensionKind,
    ResourceExtensionSchemaDispatcher,
    ResourceExtensionValueError,
    ResourceHeaders,
    ResourceSchemaId,
    ResourceStatus,
    TypeRef,
    TypeUri,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The parts of a resource that carry extension entries
#[derive(Debug, Clone, Copy)]
pub(crate) struct ResourceExtensionState<'a> {
    pub headers: &'a ResourceHeaders,
    pub status: &'a ResourceStatus,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ResourceDurableStateValidator<'a> {
    extension_schema_registry: &'a ResourceExtensionSchemaRegistry,
}

impl<'a> ResourceDurableStateValidator<'a> {
    pub fn new(extension_schema_registry: &'a ResourceExtensionSchemaRegistry) -> Self {
        Self {
            extension_schema_registry,
        }
    }

    /// Checks the labels, annotations and conditions a write adds or changes
    /// against `stored`, the state last saved. An entry equal to the stored
    /// one is not checked again, so a schema change never blocks a write that
    /// leaves the entry alone. Without a stored state every entry is checked
    pub(crate) fn validate_changes(
        &self,
        schema: &TypeUri,
        state: ResourceExtensionState<'_>,
        stored: Option<ResourceExtensionState<'_>>,
    ) -> Result<(), ResourceDurableStateValidationError> {
        let labels = Self::changed_entries(
            &state.headers.labels.entries,
            stored.map(|stored| &stored.headers.labels.entries),
        );
        let annotations = Self::changed_entries(
            &state.headers.annotations.entries,
            stored.map(|stored| &stored.headers.annotations.entries),
        );
        let conditions = Self::changed_entries(
            &state.status.conditions.entries,
            stored.map(|stored| &stored.status.conditions.entries),
        );
        if labels.is_empty() && annotations.is_empty() && conditions.is_empty() {
            return Ok(());
        }

        let resource_schema = ResourceSchemaId::parse(schema.as_str())?;
        self.validate_header_extensions(ResourceExtensionKind::Label, &labels, &resource_schema)?;
        self.validate_header_extensions(
            ResourceExtensionKind::Annotation,
            &annotations,
            &resource_schema,
        )?;
        self.validate_conditions(&conditions, &resource_schema)
    }

    fn validate_header_extensions(
        &self,
        kind: ResourceExtensionKind,
        entries: &[(&TypeRef, &ResourceExtensionValue)],
        resource_schema: &ResourceSchemaId,
    ) -> Result<(), ResourceDurableStateValidationError> {
        for &(key, value) in entries {
            match key {
                TypeRef::Uri(uri) => {
                    let registration = self
                        .extension_schema_registry
                        .resolve_uri(kind, uri, resource_schema)
                        .map_err(ResourceDurableStateValidationError::ExtensionResolution)?;

                    Self::validate_extension_value(
                        kind,
                        key,
                        uri,
                        value,
                        registration.dispatcher().as_ref(),
                    )?;
                }
                TypeRef::Name(_) => {
                    if self
                        .extension_schema_registry
                        .resolve(kind, key, resource_schema)
                        .map_err(ResourceDurableStateValidationError::ExtensionResolution)?
                        .is_some()
                    {
                        return Err(
                            ResourceDurableStateValidationError::NonCanonicalExtensionKey {
                                kind,
                                key: key.clone(),
                            },
                        );
                    }
                }
            }
        }

        Ok(())
    }

    fn validate_conditions(
        &self,
        entries: &[(&TypeRef, &ResourceExtensionValue)],
        resource_schema: &ResourceSchemaId,
    ) -> Result<(), ResourceDurableStateValidationError> {
        for &(key, value) in entries {
            let TypeRef::Uri(uri) = key else {
                return Err(
                    ResourceDurableStateValidationError::NonCanonicalExtensionKey {
                        kind: ResourceExtensionKind::Condition,
                        key: key.clone(),
                    },
                );
            };

            let registration = self
                .extension_schema_registry
                .resolve_uri(ResourceExtensionKind::Condition, uri, resource_schema)
                .map_err(ResourceDurableStateValidationError::ExtensionResolution)?;

            Self::validate_extension_value(
                ResourceExtensionKind::Condition,
                key,
                uri,
                value,
                registration.dispatcher().as_ref(),
            )?;
            if let Some(condition) = registration.condition() {
                Self::validate_condition_size(condition, key, uri, value)?;
            }
        }

        Ok(())
    }

    fn validate_condition_size(
        condition: &ResourceConditionSchemaMeta,
        key: &TypeRef,
        uri: &TypeUri,
        value: &ResourceExtensionValue,
    ) -> Result<(), ResourceDurableStateValidationError> {
        let json = match value {
            ResourceExtensionValue::Typed(typed) => typed.extension_to_json().map_err(|error| {
                ResourceDurableStateValidationError::InvalidExtensionValue {
                    kind: ResourceExtensionKind::Condition,
                    key: key.clone(),
                    error: ResourceExtensionValueError::from_error(error),
                }
            })?,
            ResourceExtensionValue::Unresolved(json) => json.clone(),
        };

        Ok(condition.check_serialized_size(uri, &json)?)
    }

    /// A typed value is valid by construction, but only under the key of its
    /// own type: the maps are public, so nothing else ties a typed value to
    /// its key. Stored JSON is parsed to check it and stays as loaded.
    fn validate_extension_value(
        kind: ResourceExtensionKind,
        key: &TypeRef,
        uri: &TypeUri,
        value: &ResourceExtensionValue,
        dispatcher: &dyn ResourceExtensionSchemaDispatcher,
    ) -> Result<(), ResourceDurableStateValidationError> {
        let result = match value {
            ResourceExtensionValue::Typed(typed) => {
                if typed.extension_type_uri() == uri.as_str() {
                    Ok(())
                } else {
                    Err(ResourceExtensionValueError::new(format!(
                        "holds a value of type '{}'",
                        typed.extension_type_uri()
                    )))
                }
            }
            ResourceExtensionValue::Unresolved(json) => {
                dispatcher.parse_value(json.clone()).map(|_| ())
            }
        };

        result.map_err(
            |error| ResourceDurableStateValidationError::InvalidExtensionValue {
                kind,
                key: key.clone(),
                error,
            },
        )
    }

    fn changed_entries<'e, V: PartialEq>(
        entries: &'e BTreeMap<TypeRef, V>,
        stored: Option<&BTreeMap<TypeRef, V>>,
    ) -> Vec<(&'e TypeRef, &'e V)> {
        entries
            .iter()
            .filter(|(key, value)| stored.and_then(|stored| stored.get(*key)) != Some(*value))
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
