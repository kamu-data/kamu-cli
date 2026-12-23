// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::{TaskSpecCanonicalizationError, TypedTaskKind};

use crate::task_kinds::odf_task_kind_fields;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// ODF's `Reset`: moves the dataset's `HEAD` back. Only a reset of `head` is
/// supported
pub struct ResetTaskKind;

impl TypedTaskKind for ResetTaskKind {
    const KIND: &'static str = "Reset";
    const ALIASES: &'static [&'static str] = &["reset"];
    const HAS_TARGET: bool = true;

    type Spec = odf::metadata::tasks::TaskSpecReset;

    odf_task_kind_fields!(TaskSpecReset, TaskSpecInputReset);

    fn canonicalized(mut spec: Self::Spec) -> Result<Self::Spec, TaskSpecCanonicalizationError> {
        let reference = spec
            .r#ref
            .get_or_insert_with(|| odf::metadata::tasks::TaskSpecReset::default_ref().into());
        if reference != odf::BlockRef::Head.as_str() {
            return Err(TaskSpecCanonicalizationError::refused(format!(
                "a reset of the reference '{reference}' is not supported, only of 'head'"
            )));
        }
        Ok(spec)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
