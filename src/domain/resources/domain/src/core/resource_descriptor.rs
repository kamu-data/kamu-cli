// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::TypeUri;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait ResourceSchemaProvider {
    /// The canonical schema URL as a `&'static str`: the dill `#[meta]` key of
    /// the type's dispatchers and controllers, which must be const-evaluable.
    /// [`Self::type_uri`] is the same value as a `TypeUri`.
    const SCHEMA_STR: &'static str;

    /// The canonical schema URL (resource type identity) as an ODF `TypeUri`.
    ///
    /// Backed by a `'static` value (typically a `LazyLock<TypeUri>`), so the
    /// returned reference lives for the whole program.
    fn type_uri() -> &'static TypeUri;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
