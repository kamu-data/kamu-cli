// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Typed value of a label, annotation or condition, parsed from the JSON it
/// is authored and stored as. Parsing checks every rule of the schema, so a
/// parsed value is valid by construction and needs no further checks.
pub trait ResourceExtensionValueType: Sized {
    type ParseError: std::error::Error;

    fn parse(value: &serde_json::Value) -> Result<Self, Self::ParseError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
