// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use crate::{
    Description,
    RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_URI,
    ResourceExtensionValueType,
    TypeRef,
    TypeUri,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn description_annotation_type_ref() -> TypeRef {
    TypeRef::Uri(TypeUri::new_unchecked(
        RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_URI,
    ))
}

/// The description, when one is set and valid
pub fn get_description(annotations: &BTreeMap<TypeRef, serde_json::Value>) -> Option<Description> {
    annotations
        .get(&description_annotation_type_ref())
        .and_then(|value| Description::parse(value).ok())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
