// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::TypedTaskKind;

use crate::task_kinds::odf_task_kind_fields;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// ODF's `Transform`: runs a derivative's transformation on new input data
pub struct TransformTaskKind;

impl TypedTaskKind for TransformTaskKind {
    const KIND: &'static str = "Transform";
    const ALIASES: &'static [&'static str] = &["transform"];
    const HAS_TARGET: bool = true;

    type Spec = odf::metadata::tasks::TaskSpecTransform;

    odf_task_kind_fields!(TaskSpecTransform, TaskSpecInputTransform);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
