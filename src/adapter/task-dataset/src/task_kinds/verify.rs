// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::{ConcurrencyKey, TaskResourceSpec, TypedTaskKind};

use crate::task_kinds::odf_task_kind_fields;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// ODF's `Verify`: checks the integrity of a dataset, and replays its transformations if asked
pub struct VerifyTaskKind;

impl TypedTaskKind for VerifyTaskKind {
    const KIND: &'static str = "Verify";
    const ALIASES: &'static [&'static str] = &["verify"];
    const HAS_TARGET: bool = true;

    type Spec = odf::metadata::tasks::TaskSpecVerify;

    odf_task_kind_fields!(TaskSpecVerify, TaskSpecInputVerify);

    /// A verification only reads, so it never waits for other work on its
    /// target
    fn concurrency_key(_spec: &TaskResourceSpec) -> Option<ConcurrencyKey> {
        None
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
