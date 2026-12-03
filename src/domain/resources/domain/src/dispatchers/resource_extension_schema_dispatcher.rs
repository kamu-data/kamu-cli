// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::ResourceExtensionValueError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait ResourceExtensionSchemaDispatcher: Send + Sync {
    /// The type URI of the values `parse_value` returns, which must be the
    /// URI the schema is registered under
    fn value_type_uri(&self) -> &'static str;

    /// The value parsed into the schema's type, so a valid value is checked
    /// once and kept typed
    fn parse_value(
        &self,
        value: &serde_json::Value,
    ) -> Result<odf::metadata::resources::ResourceExtensionValue, ResourceExtensionValueError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
