// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::{RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_URI, TypeRef, TypeUri};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn description_annotation_type_ref() -> TypeRef {
    TypeRef::Uri(TypeUri::new_unchecked(
        RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_URI,
    ))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
