// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use event_sourcing::*;
use kamu_resources::{
    DeclarativeResource,
    DeclarativeResourceState,
    ResourceEventStore,
    ResourceListColumnDataType,
    ResourceListColumnDefinition,
    ResourceListColumnValue,
    ResourceListColumnValueView,
    ResourceListColumnVisibility,
    ResourcePresentation,
    ResourcePresentationDefinition,
    ResourceSchemaProvider,
    ResourceStatusRules,
    TypeUri,
};

use crate::{VariableSetSpec, VariableSetSpecInput, VariableSetState};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Aggregate, Debug)]
pub struct VariableSetResource(
    pub(crate) Aggregate<VariableSetState, ResourceEventStore<VariableSetState>>,
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl VariableSetResource {
    // "variableset" (lowercase-of-canonical) is deliberately omitted: matching
    // is already case-insensitive, so it would collide with the canonical name.
    kamu_resources::declare_resource_selector_constants!("VariableSet", ["variablesets", "vs"]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceSchemaProvider for VariableSetResource {
    const SCHEMA_STR: &'static str = odf::metadata::config::VariableSet::type_uri_str();

    fn type_uri() -> &'static TypeUri {
        odf::metadata::config::VariableSet::type_uri()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl DeclarativeResource for VariableSetResource {
    type Spec = VariableSetSpec;
    type SpecInput = VariableSetSpecInput;
    type ResourceState = VariableSetState;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceStatusRules for VariableSetResource {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourcePresentation for VariableSetResource {
    const PRESENTATION: ResourcePresentationDefinition = ResourcePresentationDefinition::new(
        Self::CANONICAL_SELECTOR_NAME,
        Self::SELECTOR_ALIASES,
        &[ResourceListColumnDefinition {
            key: "variables",
            header: "Variables",
            data_type: ResourceListColumnDataType::UInt64,
            visibility: ResourceListColumnVisibility::Default,
        }],
    );

    fn list_column_values(state: &Self::ResourceState) -> Vec<ResourceListColumnValueView> {
        vec![ResourceListColumnValueView {
            key: "variables".to_string(),
            value: ResourceListColumnValue::UInt64(
                u64::try_from(state.spec().variables.entries.len()).unwrap(),
            ),
        }]
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
