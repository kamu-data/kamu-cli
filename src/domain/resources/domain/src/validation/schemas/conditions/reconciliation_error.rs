// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use odf::metadata::resources::ResourceConditionType;

use crate::{ReconciliationError, ResourceExtensionValueError, ResourceExtensionValueType};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI: &str =
    "https://opendatafabric.org/schemas/resources/v1alpha1/ReconciliationError";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceExtensionValueType for ReconciliationError {
    type ParseError = ResourceExtensionValueError;

    fn parse(value: &serde_json::Value) -> Result<Self, Self::ParseError> {
        Self::from_json(value.clone()).map_err(|err| {
            ResourceExtensionValueError::new(format!("condition value is invalid: {err}"))
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
